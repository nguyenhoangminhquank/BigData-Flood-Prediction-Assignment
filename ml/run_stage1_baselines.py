import pandas as pd
from pyspark.sql import functions as F

from ml.config import DATA_RAW_CSV, REPORTS_DIR
from ml.features import build_features_and_targets, create_local_spark, load_raw_csv, split_temporal
from ml.metrics import evaluate_classification, evaluate_regression


def main():
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    spark = create_local_spark("stage1-baselines")

    print(f"=== 1. Đọc dữ liệu từ: {DATA_RAW_CSV} ===")
    raw_df = load_raw_csv(spark, DATA_RAW_CSV)
    raw_df.cache()

    # Kiểm tra nhanh đặc tính dữ liệu & quyết định monsoon_season
    print("\n--- Kiểm tra nhanh cấu trúc dữ liệu ---")
    print("Tổng số dòng gốc:", raw_df.count())
    print("Số trạm:", raw_df.select("station_id").distinct().count())
    raw_df.select(
        F.min("event_time").alias("min_date"),
        F.max("event_time").alias("max_date"),
        F.round(F.avg("flood_event_occurred") * 100, 3).alias("flood_rate_pct"),
    ).show()

    print("--- Kiểm tra monsoon_season theo tháng ---")
    (
        raw_df.withColumn("m", F.month("event_time"))
              .groupBy("m")
              .agg(
                  F.min("monsoon_season").alias("min_monsoon"),
                  F.max("monsoon_season").alias("max_monsoon"),
                  F.round(F.avg("monsoon_season"), 3).alias("avg_monsoon"),
              )
              .orderBy("m")
              .show(12)
    )

    # 2. Tạo đặc trưng & chia tập theo thời gian
    print("=== 2. Tạo đặc trưng Window & chia tập Train / Val / Test ===")
    feat_df = build_features_and_targets(raw_df, level_input_col="level_input", target_level_col="river_level_m")
    train_df, val_df, test_df = split_temporal(feat_df)
    train_df.cache()
    val_df.cache()
    test_df.cache()

    for name, part in [("Train (2000-2018)", train_df), ("Val   (2019-2021)", val_df), ("Test  (2022-2024)", test_df)]:
        row = part.agg(
            F.count("*").alias("n"),
            F.sum("target_flood_next").alias("n_flood"),
            F.round(F.avg("target_flood_next") * 100, 3).alias("flood_pct"),
        ).collect()[0]
        print(f"  {name}: {row['n']:>7} dòng | ngập: {int(row['n_flood']):>5} ({row['flood_pct']}%)")

    # 3. Baseline Hồi quy 1: Persistence (ngày mai = hôm nay)
    reg_results = []
    for split_name, part in [("Val", val_df), ("Test", test_df)]:
        pers_df = part.withColumn("level_pred", F.col("level_t"))
        m = evaluate_regression(pers_df, pred_col="level_pred")
        reg_results.append({"Model": "Persistence", "Split": split_name, **m})

    # 4. Baseline Hồi quy 2: Climatology (trung bình mực nước theo station_id x target_month CHỈ trên Train)
    clim_table = (
        train_df.groupBy("station_id", "target_month")
                .agg(F.avg("target_level_next").alias("clim_pred"))
    )
    for split_name, part in [("Val", val_df), ("Test", test_df)]:
        clim_df = part.join(clim_table, on=["station_id", "target_month"], how="left")
        m = evaluate_regression(clim_df, pred_col="clim_pred")
        reg_results.append({"Model": "Climatology", "Split": split_name, **m})

    # 5. Baseline Phân loại: Persistence (ngày mai ngập nếu hôm nay ngập)
    clf_results = []
    for split_name, part in [("Val", val_df), ("Test", test_df)]:
        pers_clf_df = part.withColumn("flood_pred", F.col("flood_today"))
        m = evaluate_classification(pers_clf_df, pred_col="flood_pred")
        clf_results.append({"Model": "Persistence", "Split": split_name, **m})

    # In và lưu kết quả Chặng 1
    reg_pd = pd.DataFrame(reg_results)
    clf_pd = pd.DataFrame(clf_results)

    print("\n=== KẾT QUẢ BASELINE HỒI QUY (MỰC NƯỚC t+1) ===")
    print(reg_pd.to_string(index=False))

    print("\n=== KẾT QUẢ BASELINE PHÂN LOẠI (NGẬP t+1) ===")
    print(clf_pd.to_string(index=False))

    reg_pd.to_csv(REPORTS_DIR / "stage1_regression_baselines.csv", index=False)
    clf_pd.to_csv(REPORTS_DIR / "stage1_classification_baselines.csv", index=False)
    print(f"\nĐã lưu báo cáo Chặng 1 tại: {REPORTS_DIR}")

    spark.stop()


if __name__ == "__main__":
    main()