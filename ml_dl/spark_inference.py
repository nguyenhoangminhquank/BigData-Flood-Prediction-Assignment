from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from ml_dl.config import (
    CONTEXT_FEATURES_A,
    CONTEXT_FEATURES_B,
    PAST_SEQ_FEATURES,
    SEQ_LEN,
    TABULAR_FEATURES_A,
    TABULAR_FEATURES_B,
)
from ml_dl.onnx_inference import ONNXFloodPredictor

DEFAULT_SCENARIO_MODELS: Dict[str, Tuple[str, str]] = {
    "A": ("bigru", "bigru"),    # Kịch bản A: BiGRU+Attention (Reg + Clf)
    "B": ("resmlp", "tft"),     # Kịch bản B: ResidualMLP+Emb (Reg) + TFT (Clf)
}

RAW_PRED_SCHEMA = StructType([
    StructField("station_id", StringType(), False),
    StructField("event_time_str", StringType(), False),
    StructField("scenario", StringType(), False),
    StructField("level_pred", DoubleType(), False),
    StructField("flood_prob", DoubleType(), False),
    StructField("basin", StringType(), False),
])

FINAL_PRED_SCHEMA = StructType([
    StructField("station_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("scenario", StringType(), False),
    StructField("level_pred", DoubleType(), False),
    StructField("flood_prob", DoubleType(), False),
    StructField("basin", StringType(), False),
])


class SparkONNXFloodPredictor:
    """
    Cầu nối tầng Gold (Spark Structured Streaming) <-> ONNX Deep Learning (CPU).
    Nạp sẵn 4 ONNX session một lần tại Driver; trả về Spark DataFrame khớp 1-1 với ml.inference.FloodPredictor.
    """

    def __init__(
        self,
        scenario_models: Dict[str, Tuple[str, str]] = None,
        artifacts_dir: Path = None,
    ):
        self.scenario_models = scenario_models or DEFAULT_SCENARIO_MODELS
        self.predictors: Dict[str, ONNXFloodPredictor] = {}
        self.thresholds: Dict[str, float] = {}

        for sc, (reg_m, clf_m) in self.scenario_models.items():
            pred = ONNXFloodPredictor(
                scenario=sc,
                reg_model=reg_m,
                clf_model=clf_m,
                artifacts_dir=artifacts_dir,
            )
            self.predictors[sc] = pred
            self.thresholds[sc] = pred.threshold

    def describe(self) -> str:
        parts = []
        for sc, (reg_m, clf_m) in self.scenario_models.items():
            parts.append(f"{sc}=(reg:{reg_m}, clf:{clf_m}, thr={self.thresholds[sc]:.4f})")
        return " | ".join(parts)

    def _build_ready_features(self, pdf: pd.DataFrame):
        """
        Tạo đồng thời bảng đặc trưng (10/11 cột), chuỗi quá khứ (N, 7, 5) và ngữ cảnh (N, 4/5)
        cho các dòng is_new=True có đủ đúng 6 ngày lịch sử liền trước.
        """
        if pdf.empty:
            return None

        pdf = pdf.copy()
        pdf["event_time_utc"] = pd.to_datetime(pdf["event_time_str"], format="%Y-%m-%dT%H:%M:%SZ", utc=True)
        pdf["is_new"] = pdf["is_new"].fillna(False).astype(bool)

        # Sắp xếp is_new tăng dần để nếu có trùng ngày thì giữ bản ghi mới nhất từ micro-batch Silver
        pdf = (
            pdf.sort_values(["station_id", "event_time_utc", "is_new"])
               .drop_duplicates(subset=["station_id", "event_time_utc"], keep="last")
               .reset_index(drop=True)
        )

        pdf["level_input"] = pdf["level_filtered"].astype(np.float64)
        pdf["rainfall_mm"] = pdf["rainfall_mm"].astype(np.float64)
        month = pdf["event_time_utc"].dt.month.astype(np.float64)
        pdf["month"] = month
        pdf["sin_month"] = np.sin(2.0 * np.pi * month / 12.0)
        pdf["cos_month"] = np.cos(2.0 * np.pi * month / 12.0)

        # Lịch sử từ sensor_readings không lưu monsoon_season -> suy ra trực tiếp (khớp 100% dữ liệu gốc)
        inferred_monsoon = ((month >= 6) & (month <= 10)).astype(np.float64)
        if "monsoon_season" in pdf.columns:
            pdf["monsoon_season"] = pdf["monsoon_season"].astype(np.float64).fillna(inferred_monsoon)
        else:
            pdf["monsoon_season"] = inferred_monsoon

        # Đặc trưng lag/rolling dạng bảng cho ResidualMLP
        g = pdf.groupby("station_id", sort=False)
        pdf["level_t"] = pdf["level_input"]
        pdf["level_lag_1"] = g["level_input"].shift(1)
        pdf["rain_lag_1"] = g["rainfall_mm"].shift(1)
        pdf["rain_lag_2"] = g["rainfall_mm"].shift(2)
        pdf["rain_sum_3d"] = g["rainfall_mm"].transform(lambda s: s.rolling(3, min_periods=3).sum())
        pdf["rain_sum_7d"] = g["rainfall_mm"].transform(lambda s: s.rolling(7, min_periods=7).sum())

        # Đặc trưng lịch đã biết của ngày được dự báo t+1
        next_time = pdf["event_time_utc"] + pd.Timedelta(days=1)
        next_month = next_time.dt.month.astype(np.float64)
        pdf["target_time_str"] = next_time.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        pdf["sin_month_next"] = np.sin(2.0 * np.pi * next_month / 12.0)
        pdf["cos_month_next"] = np.cos(2.0 * np.pi * next_month / 12.0)
        pdf["monsoon_next"] = ((next_month >= 6) & (next_month <= 10)).astype(np.float64)

        tab_a_list, tab_b_list = [], []
        seq_list, ctx_a_list, ctx_b_list = [], [], []
        meta_frames = []

        for _, grp in pdf.groupby("station_id", sort=True):
            n_rows = len(grp)
            if n_rows < SEQ_LEN:
                continue

            past_mat = grp[PAST_SEQ_FEATURES].to_numpy(dtype=np.float64)
            wins = sliding_window_view(past_mat, window_shape=SEQ_LEN, axis=0)
            wins = np.transpose(wins, (0, 2, 1))  # (n_rows - 6, 7, 5)

            sub = grp.iloc[SEQ_LEN - 1 :]
            times_d = grp["event_time_utc"].to_numpy(dtype="datetime64[D]")
            span_ok = (times_d[SEQ_LEN - 1 :] - times_d[: n_rows - SEQ_LEN + 1]) == np.timedelta64(SEQ_LEN - 1, "D")
            valid_mask = span_ok & sub["is_new"].to_numpy(dtype=bool)

            if not np.any(valid_mask):
                continue

            sub_v = sub.loc[valid_mask]
            seq_list.append(wins[valid_mask])
            tab_a_list.append(sub_v[TABULAR_FEATURES_A].to_numpy(dtype=np.float64))
            tab_b_list.append(sub_v[TABULAR_FEATURES_B].to_numpy(dtype=np.float64))
            ctx_a_list.append(sub_v[CONTEXT_FEATURES_A].to_numpy(dtype=np.float64))
            ctx_b_list.append(sub_v[CONTEXT_FEATURES_B].to_numpy(dtype=np.float64))
            meta_frames.append(sub_v[["station_id", "target_time_str", "basin"]])

        if not meta_frames:
            return None

        meta_df = pd.concat(meta_frames, ignore_index=True)
        return {
            "meta": meta_df,
            "x_seq": np.concatenate(seq_list, axis=0),
            "x_tab": {"A": np.concatenate(tab_a_list, axis=0), "B": np.concatenate(tab_b_list, axis=0)},
            "x_ctx": {"A": np.concatenate(ctx_a_list, axis=0), "B": np.concatenate(ctx_b_list, axis=0)},
        }

    def predict_from_combined(self, spark: SparkSession, combined_df: DataFrame) -> DataFrame:
        """Nhận DataFrame `combined` (new + 6 ngày lịch sử) từ gold.py, trả về DataFrame `predictions`."""
        pdf = (
            combined_df.select(
                "station_id",
                F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time_str"),
                "basin",
                "rainfall_mm",
                "level_filtered",
                "soil_moisture_percent",
                "rainfall_forecast_next",
                "monsoon_season",
                "is_new",
            )
            .toPandas()
        )

        feats = self._build_ready_features(pdf)
        if feats is None:
            return spark.createDataFrame([], schema=FINAL_PRED_SCHEMA)

        meta = feats["meta"]
        station_ids = meta["station_id"].astype(str).tolist()
        basins = meta["basin"].astype(str).tolist()
        event_time_strs = meta["target_time_str"].astype(str).tolist()

        out_frames = []
        for sc, predictor in self.predictors.items():
            level_pred, flood_prob, _ = predictor.predict_batch(
                x_tab_raw=feats["x_tab"][sc],
                x_seq_raw=feats["x_seq"],
                x_ctx_raw=feats["x_ctx"][sc],
                station_ids=station_ids,
                basins=basins,
            )
            out_frames.append(pd.DataFrame({
                "station_id": station_ids,
                "event_time_str": event_time_strs,
                "scenario": sc,
                "level_pred": level_pred.astype(np.float64),
                "flood_prob": flood_prob.astype(np.float64),
                "basin": basins,
            }))

        out_pdf = pd.concat(out_frames, ignore_index=True)
        sdf = spark.createDataFrame(out_pdf, schema=RAW_PRED_SCHEMA)
        return (
            sdf.withColumn("event_time", F.to_timestamp("event_time_str", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
               .select("station_id", "event_time", "scenario", "level_pred", "flood_prob", "basin")
        )