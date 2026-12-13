import argparse
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import List

import numpy as np
import pandas as pd
import yaml
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType

from ml.config import (
    ARTIFACTS_DIR,
    DATA_NOISY_DIR,
    DATA_RAW_CSV,
    DATA_SILVER_DIR,
    FEATURES_SCENARIO_A,
    FEATURES_SCENARIO_B,
    REPORTS_DIR,
    SEED,
)
from ml.features import (
    build_features_and_targets,
    create_local_spark,
    load_raw_csv,
    split_temporal,
)
from ml.metrics import (
    compute_pr_curve,
    evaluate_classification,
    evaluate_regression,
    select_threshold_for_recall,
)


def cast_features_double(df: DataFrame, feature_cols: List[str]) -> DataFrame:
    """Ép tất cả cột đặc trưng sang DoubleType (bắt buộc cho Spark ML Imputer)."""
    for col_name in feature_cols:
        df = df.withColumn(col_name, F.col(col_name).cast(DoubleType()))
    return df


def add_balanced_class_weights(train_df: DataFrame, label_col: str = "target_flood_next") -> DataFrame:
    """Tính weightCol cân bằng lớp chỉ trên tập Train."""
    counts = train_df.groupBy(label_col).count().collect()
    count_map = {int(r[label_col]): int(r["count"]) for r in counts}
    n_neg = count_map.get(0, 1)
    n_pos = count_map.get(1, 1)
    total = n_neg + n_pos

    w_neg = total / (2.0 * n_neg)
    w_pos = total / (2.0 * n_pos)
    print(f"  [Class Weights] n_neg={n_neg}, n_pos={n_pos} => w0={w_neg:.4f}, w1={w_pos:.4f}")

    return train_df.withColumn(
        "class_weight",
        F.when(F.col(label_col) == 1, F.lit(w_pos)).otherwise(F.lit(w_neg)),
    )


def build_ml_pipeline(feature_cols: List[str], estimator) -> Pipeline:
    """Đóng gói Imputer (median) + VectorAssembler + Model thành 1 Pipeline duy nhất."""
    imputed_cols = [f"{c}__imp" for c in feature_cols]
    imputer = Imputer(
        inputCols=feature_cols,
        outputCols=imputed_cols,
        strategy="median",
    )
    assembler = VectorAssembler(
        inputCols=imputed_cols,
        outputCol="features",
        handleInvalid="keep",
    )
    return Pipeline(stages=[imputer, assembler, estimator])


def extract_model_explainability(model, feature_cols: List[str], model_name: str, scenario: str) -> List[dict]:
    """Trích xuất hệ số (Linear/Logistic) hoặc Feature Importance (GBT/RF)."""
    est = model.stages[-1]
    rows = []
    if hasattr(est, "featureImportances"):
        values = est.featureImportances.toArray()
        metric_type = "importance"
    elif hasattr(est, "coefficients"):
        values = est.coefficients.toArray()
        metric_type = "coefficient"
    else:
        return rows

    for feat, val in zip(feature_cols, values):
        rows.append({
            "Scenario": scenario,
            "Model": model_name,
            "MetricType": metric_type,
            "Feature": feat,
            "Value": round(float(val), 6),
        })
    if hasattr(est, "intercept"):
        rows.append({
            "Scenario": scenario,
            "Model": model_name,
            "MetricType": "intercept",
            "Feature": "_intercept",
            "Value": round(float(est.intercept), 6),
        })
    return rows


def get_git_commit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(ARTIFACTS_DIR.parent.parent),
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except Exception:
        return "unknown"


def apply_deterministic_forecast_noise(df: DataFrame, forecast_noise: float) -> DataFrame:
    """Cộng nhiễu ±forecast_noise theo hash (station_id, ngày, SEED)."""
    if forecast_noise <= 0.0:
        return df
    u = (
        F.xxhash64(
            F.col("station_id"),
            F.date_format(F.col("event_time"), "yyyy-MM-dd"),
            F.lit(SEED),
        ).cast(DoubleType())
        / F.lit(9223372036854775808.0)
    )
    noise_factor = F.lit(1.0) + u * F.lit(forecast_noise)
    return df.withColumn(
        "rainfall_forecast_next",
        F.when(
            F.col("rainfall_forecast_next").isNotNull(),
            F.greatest(F.lit(0.0), F.col("rainfall_forecast_next") * noise_factor),
        ),
    )


def read_parquet_safe(spark, path: Path) -> DataFrame:
    """Đổi TIMESTAMP(NANOS) từ pandas/pyarrow sang microsecond để Spark 3.5 đọc được."""
    import tempfile
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.read_table(str(path))
    fields, cols = [], []
    for field, col in zip(table.schema, table.columns):
        if pa.types.is_timestamp(field.type) and field.type.unit == "ns":
            us_type = pa.timestamp("us", tz=field.type.tz)
            fields.append(pa.field(field.name, us_type, nullable=field.nullable))
            cols.append(col.cast(us_type, safe=False))
        else:
            fields.append(field)
            cols.append(col)
    tmp_file = Path(tempfile.gettempdir()) / f"spark_us_{path.stem}.parquet"
    pq.write_table(pa.Table.from_arrays(cols, schema=pa.schema(fields)), str(tmp_file))
    return spark.read.parquet(str(tmp_file))


def load_input_dataframe(spark, source: str, forecast_noise: float) -> DataFrame:
    """Đọc raw, noisy (readings + ground_truth) hoặc silver (silver_batch)."""
    if source == "raw":
        raw_df = load_raw_csv(spark, DATA_RAW_CSV)
        feat_df = build_features_and_targets(
            raw_df, level_input_col="level_input",
            target_level_col="river_level_m", forecast_noise_pct=0.0,
        )
        return apply_deterministic_forecast_noise(feat_df, forecast_noise)

    readings_df = read_parquet_safe(spark, DATA_NOISY_DIR / "v1" / "readings.parquet").select(
        "message_id", "station_id",
        F.to_timestamp("event_time").alias("event_time"),
        F.col("rainfall_mm").cast(DoubleType()).alias("rainfall_mm"),
        F.col("rainfall_forecast_next").cast(DoubleType()).alias("rainfall_forecast_next"),
        F.col("soil_moisture_percent").cast(DoubleType()).alias("soil_moisture_percent"),
        F.col("monsoon_season").cast("int").alias("monsoon_season"),
        F.col("water_level_m").cast(DoubleType()).alias("level_noisy"),
    )
    gt_df = read_parquet_safe(spark, DATA_NOISY_DIR / "v1" / "ground_truth.parquet").select(
        "message_id",
        F.col("level_true").cast(DoubleType()).alias("river_level_m"),
        F.col("flood_event_occurred").cast("int").alias("flood_event_occurred"),
    )
    base_df = readings_df.join(gt_df, on="message_id", how="inner")

    if source == "noisy":
        feat_df = build_features_and_targets(
            base_df, level_input_col="level_noisy",
            target_level_col="river_level_m", forecast_noise_pct=0.0,
        )
        return apply_deterministic_forecast_noise(feat_df, forecast_noise)

    if source == "silver":
        silver_batch_dir = DATA_SILVER_DIR.parent / "silver_batch"
        silver_path = silver_batch_dir if silver_batch_dir.exists() else DATA_SILVER_DIR
        print(f"  [Silver Input] Đọc dữ liệu đã lọc Kalman từ: {silver_path}")
        silver_df = spark.read.parquet(str(silver_path)).select(
            "message_id", F.col("level_filtered").cast(DoubleType()).alias("level_filtered"),
        )
        joined = base_df.join(silver_df, on="message_id", how="inner")
        feat_df = build_features_and_targets(
            joined, level_input_col="level_filtered",
            target_level_col="river_level_m", forecast_noise_pct=0.0,
        )
        return apply_deterministic_forecast_noise(feat_df, forecast_noise)

    raise ValueError(f"Nguồn không hợp lệ: {source}")


def parse_args():
    parser = argparse.ArgumentParser(description="Chặng 2: Huấn luyện & đánh giá mô hình Spark MLlib")
    parser.add_argument("--source", choices=["raw", "noisy", "silver"], default="raw")
    parser.add_argument("--forecast-noise", type=float, default=0.0, help="Sai số dự báo mưa ngày t+1 (ví dụ 0.2 cho ±20%)")
    parser.add_argument("--min-recall", type=float, default=0.90, help="Ngưỡng Recall tối thiểu khi chọn threshold trên Validation")
    parser.add_argument("--save-models", action="store_true", help="Lưu PipelineModel tốt nhất và thresholds.yaml vào ml/artifacts/")
    parser.add_argument("--tag", type=str, default=None, help="Hậu tố tên file báo cáo (mặc định theo source + noise)")
    return parser.parse_args()


def main():
    args = parse_args()
    tag = args.tag or f"{args.source}_noise{int(args.forecast_noise * 100)}"
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    models_dir = ARTIFACTS_DIR / "models"
    if args.save_models:
        models_dir.mkdir(parents=True, exist_ok=True)

    spark = create_local_spark(f"stage2-train-{tag}")
    print(f"=== CHẶNG 2: source={args.source} | forecast_noise=±{args.forecast_noise*100:.0f}% | min_recall={args.min_recall} ===")

    feat_df = load_input_dataframe(spark, args.source, args.forecast_noise)
    feat_df = cast_features_double(feat_df, FEATURES_SCENARIO_B)

    train_df, val_df, test_df = split_temporal(feat_df)
    train_df = add_balanced_class_weights(train_df)

    train_df.cache()
    val_df.cache()
    test_df.cache()
    print(f"  Train={train_df.count()} | Val={val_df.count()} | Test={test_df.count()}")

    scenarios = {
        "A": FEATURES_SCENARIO_A,
        "B": FEATURES_SCENARIO_B,
    }

    reg_rows = []
    clf_rows = []
    explain_rows = []
    pr_curve_rows = []
    thresholds_config = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": args.source,
        "noise_version": "v1" if args.source in ("noisy", "silver") else "none",
        "seed": SEED,
        "git_commit": get_git_commit(),
        "spark_version": spark.version,
        "forecast_noise_pct": args.forecast_noise,
        "min_recall_target": args.min_recall,
        "scenarios": {},
    }

    sample_station_id = "ASIA_0009"
    sample_pred_dfs = []

    for sc_name, feat_cols in scenarios.items():
        print(f"\n==================== KỊCH BẢN {sc_name} ({len(feat_cols)} đặc trưng) ====================")

        # ---------------- 1. BÀI TOÁN HỒI QUY ----------------
        reg_estimators = {
            "LinearRegression": LinearRegression(
                featuresCol="features",
                labelCol="target_level_next",
                predictionCol="level_pred",
                regParam=0.01,
                elasticNetParam=0.0,
            ),
            "GBTRegressor": GBTRegressor(
                featuresCol="features",
                labelCol="target_level_next",
                predictionCol="level_pred",
                maxIter=50,
                maxDepth=5,
                stepSize=0.1,
                maxBins=256,
                seed=SEED,
            ),
        }

        best_reg_name = None
        best_reg_val_rmse = float("inf")
        best_reg_model = None

        for m_name, estimator in reg_estimators.items():
            print(f"  -> Huấn luyện Hồi quy: {m_name} (Kịch bản {sc_name})...")
            pipe = build_ml_pipeline(feat_cols, estimator)
            model = pipe.fit(train_df)

            explain_rows.extend(extract_model_explainability(model, feat_cols, m_name, sc_name))

            for split_name, part_df in [("Val", val_df), ("Test", test_df)]:
                preds = model.transform(part_df)
                metrics = evaluate_regression(preds, pred_col="level_pred")
                reg_rows.append({
                    "Source": args.source,
                    "ForecastNoise": args.forecast_noise,
                    "Scenario": sc_name,
                    "Model": m_name,
                    "Split": split_name,
                    **metrics,
                })
                print(
                    f"     [{split_name}] RMSE={metrics['RMSE']} | MAE={metrics['MAE']} | "
                    f"R2(NSE)={metrics['R2_NSE']} | RMSE_top5%={metrics['RMSE_top5pct']}"
                )
                if split_name == "Val" and metrics["RMSE"] < best_reg_val_rmse:
                    best_reg_val_rmse = metrics["RMSE"]
                    best_reg_name = m_name
                    best_reg_model = model

                # Lưu mẫu dự báo 1 trạm trên Test để vẽ biểu đồ thực tế vs dự báo
                # if split_name == "Test" and m_name == "GBTRegressor":
                if split_name == "Test":
                    sp_pdf = (
                        preds.filter(F.col("station_id") == sample_station_id)
                             .select(
                                 "station_id",
                                 "target_event_time",
                                 "target_level_next",
                                 "level_pred",
                                 "target_flood_next",
                             )
                             .orderBy("target_event_time")
                             .toPandas()
                    )
                    sp_pdf["scenario"] = sc_name
                    sp_pdf["model"] = m_name
                    sample_pred_dfs.append(sp_pdf)

        # ---------------- 2. BÀI TOÁN PHÂN LOẠI ----------------
        clf_estimators = {
            "LogisticRegression": LogisticRegression(
                featuresCol="features",
                labelCol="target_flood_next",
                weightCol="class_weight",
                regParam=0.01,
                maxIter=100,
            ),
            "RandomForestClassifier": RandomForestClassifier(
                featuresCol="features",
                labelCol="target_flood_next",
                weightCol="class_weight",
                numTrees=60,
                maxDepth=8,
                maxBins=256,
                seed=SEED,
            ),
        }

        best_clf_name = None
        best_clf_val_prauc = -1.0
        best_clf_model = None
        best_clf_thresh_info = None

        for m_name, estimator in clf_estimators.items():
            print(f"  -> Huấn luyện Phân loại: {m_name} (Kịch bản {sc_name})...")
            pipe = build_ml_pipeline(feat_cols, estimator)
            model = pipe.fit(train_df)

            explain_rows.extend(extract_model_explainability(model, feat_cols, m_name, sc_name))

            # Dự đoán trên Validation để chọn ngưỡng theo PR-curve
            val_preds = model.transform(val_df).withColumn(
                "flood_prob", vector_to_array(F.col("probability")).getItem(1)
            )
            val_np = val_preds.select("target_flood_next", "flood_prob").toPandas()
            y_val = val_np["target_flood_next"].to_numpy()
            p_val = val_np["flood_prob"].to_numpy()

            thresh_info = select_threshold_for_recall(y_val, p_val, min_recall=args.min_recall)
            chosen_thresh = thresh_info["threshold"]
            print(
                f"     [Val Threshold] thresh={chosen_thresh} "
                f"(Recall={thresh_info['val_recall']}, Prec={thresh_info['val_precision']}, PR-AUC={thresh_info['val_pr_auc']})"
            )

            # Lưu điểm đường cong PR (lấy mẫu đều <= 400 điểm để CSV gọn)
            precs, recs, ths, _ = compute_pr_curve(y_val, p_val)
            step = max(1, len(recs) // 400)
            for p_i, r_i, t_i in zip(precs[::step], recs[::step], ths[::step]):
                pr_curve_rows.append({
                    "Scenario": sc_name,
                    "Model": m_name,
                    "Recall": round(float(r_i), 5),
                    "Precision": round(float(p_i), 5),
                    "Threshold": round(float(t_i), 6),
                })

            # Đánh giá trên Val và Test bằng ngưỡng đã khóa từ Val
            for split_name, part_df in [("Val", val_preds), ("Test", model.transform(test_df).withColumn("flood_prob", vector_to_array(F.col("probability")).getItem(1)))]:
                scored = part_df.withColumn(
                    "flood_pred",
                    F.when(F.col("flood_prob") >= F.lit(chosen_thresh), F.lit(1)).otherwise(F.lit(0)),
                )
                metrics = evaluate_classification(scored, pred_col="flood_pred", prob_col="flood_prob")
                clf_rows.append({
                    "Source": args.source,
                    "ForecastNoise": args.forecast_noise,
                    "Scenario": sc_name,
                    "Model": m_name,
                    "Split": split_name,
                    "Threshold": chosen_thresh,
                    **metrics,
                })
                print(
                    f"     [{split_name}] Recall={metrics['Recall_POD']} | Prec={metrics['Precision']} | "
                    f"F1={metrics['F1']} | CSI={metrics['CSI']} | PR-AUC={metrics['PR_AUC']}"
                )

            if thresh_info["val_pr_auc"] > best_clf_val_prauc:
                best_clf_val_prauc = thresh_info["val_pr_auc"]
                best_clf_name = m_name
                best_clf_model = model
                best_clf_thresh_info = thresh_info

        # Lưu thông tin mô hình tốt nhất của kịch bản
        reg_path = models_dir / f"reg_scenario_{sc_name}"
        clf_path = models_dir / f"clf_scenario_{sc_name}"

        thresholds_config["scenarios"][sc_name] = {
            "features": feat_cols,
            "regression_model": best_reg_name,
            "regression_model_path": str(reg_path.relative_to(ARTIFACTS_DIR.parent.parent)),
            "classification_model": best_clf_name,
            "classification_model_path": str(clf_path.relative_to(ARTIFACTS_DIR.parent.parent)),
            "alert_threshold": best_clf_thresh_info["threshold"],
            "val_recall": best_clf_thresh_info["val_recall"],
            "val_precision": best_clf_thresh_info["val_precision"],
            "val_pr_auc": best_clf_thresh_info["val_pr_auc"],
        }

        if args.save_models:
            best_reg_model.write().overwrite().save(str(reg_path))
            best_clf_model.write().overwrite().save(str(clf_path))
            print(f"  [Saved] {best_reg_name} -> {reg_path}")
            print(f"  [Saved] {best_clf_name} -> {clf_path}")

    # Xuất báo cáo CSV & YAML
    reg_df = pd.DataFrame(reg_rows)
    clf_df = pd.DataFrame(clf_rows)
    exp_df = pd.DataFrame(explain_rows)
    pr_df = pd.DataFrame(pr_curve_rows)

    reg_df.to_csv(REPORTS_DIR / f"stage2_regression_{tag}.csv", index=False)
    clf_df.to_csv(REPORTS_DIR / f"stage2_classification_{tag}.csv", index=False)
    exp_df.to_csv(REPORTS_DIR / f"stage2_explainability_{tag}.csv", index=False)
    pr_df.to_csv(REPORTS_DIR / f"stage2_pr_curves_{tag}.csv", index=False)

    if sample_pred_dfs:
        pd.concat(sample_pred_dfs, ignore_index=True).to_csv(
            REPORTS_DIR / f"stage2_sample_{sample_station_id}_{tag}.csv", index=False
        )

    if args.save_models:
        thresh_file = ARTIFACTS_DIR / "thresholds.yaml"
        with open(thresh_file, "w", encoding="utf-8") as f:
            yaml.safe_dump(thresholds_config, f, sort_keys=False, allow_unicode=True)
        print(f"\nĐã lưu cấu hình ngưỡng cảnh báo tại: {thresh_file}")

    print("\n================ TỔNG HỢP HỒI QUY (TEST) ================")
    print(reg_df[reg_df["Split"] == "Test"].to_string(index=False))

    print("\n================ TỔNG HỢP PHÂN LOẠI (TEST) ================")
    print(clf_df[clf_df["Split"] == "Test"].to_string(index=False))

    spark.stop()


if __name__ == "__main__":
    main()