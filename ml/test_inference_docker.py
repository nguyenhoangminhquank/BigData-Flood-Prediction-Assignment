import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ml.config import DATA_RAW_CSV
from ml.features import load_raw_csv
from ml.inference import (
    FloodPredictor,
    compute_gold_features,
    format_alerts_for_kafka,
    get_pg_config_from_env,
    write_alerts_to_kafka,
    write_alerts_to_pg,
    write_predictions_to_pg,
)


def main():
    parser = argparse.ArgumentParser(description="Kiểm thử Inference tầng Gold trong container Spark")
    parser.add_argument("--send-sandbox", action="store_true", help="Gửi thử bản tin cảnh báo vào topic sandbox")
    parser.add_argument("--write-pg", action="store_true", help="Ghi thử vào PostgreSQL (yêu cầu bảng stations đã nạp)")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("ml-gold-inference-smoke-test")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=== 1. Đọc lát cắt dữ liệu Test (tháng 7-8/2024, 5 trạm đầu) ===")
    raw_df = load_raw_csv(spark, DATA_RAW_CSV)
    sample_stations = ["ASIA_0001", "ASIA_0002", "ASIA_0003", "ASIA_0009", "ASIA_0010"]
    w = Window.partitionBy("station_id").orderBy("event_time")

    # Giả lập dữ liệu tầng Silver đã lọc (dùng river_level_m làm level_filtered)
    silver_sample = (
        raw_df.filter(F.col("station_id").isin(sample_stations))
              .filter((F.col("event_time") >= "2024-06-20") & (F.col("event_time") <= "2024-09-05"))
              .withColumn("level_filtered", F.col("river_level_m"))
              .withColumn("rainfall_forecast_next", F.lead("rainfall_mm", 1).over(w))
    )

    print("=== 2. Tính đặc trưng Gold & Nạp PipelineModel từ /opt/app/ml/artifacts ===")
    gold_input = (
        compute_gold_features(silver_sample, level_col="level_filtered")
        .filter((F.col("event_time") >= "2024-07-01") & (F.col("event_time") <= "2024-08-31"))
    )

    predictor = FloodPredictor()
    predictions_df, alerts_df = predictor.predict(gold_input, scenarios=("A", "B"))
    predictions_df.cache()
    alerts_df.cache()

    print(f"Tổng số dòng dự báo (A+B): {predictions_df.count()}")
    print(f"Tổng số cảnh báo kích hoạt (A+B): {alerts_df.count()}")

    print("\n--- Mẫu bảng predictions (Kịch bản B, xác suất cao nhất) ---")
    (
        predictions_df.filter(F.col("scenario") == "B")
                      .orderBy(F.desc("flood_prob"))
                      .show(8, truncate=False)
    )

    print("--- Mẫu bản tin JSON gửi Kafka (chuẩn CONTRACT mục 4.1) ---")
    format_alerts_for_kafka(alerts_df.filter(F.col("scenario") == "B")).show(5, truncate=False)

    # Kiểm tra ghi Parquet Gold chia partition theo basin
    gold_test_path = "/opt/app/data/lake/_gold_smoke_test"
    predictions_df.write.mode("overwrite").partitionBy("basin").parquet(gold_test_path)
    print(f"[OK] Đã ghi Parquet Gold thử nghiệm tại: {gold_test_path}")

    if args.send_sandbox:
        # Chỉ gửi tối đa 10 cảnh báo vào topic `sandbox` (KHÔNG gửi vào flood-alerts)
        sample_alerts = alerts_df.filter(F.col("scenario") == "B").limit(10)
        write_alerts_to_kafka(sample_alerts, bootstrap_servers="kafka:9092", topic="sandbox")
        print("[OK] Đã đẩy mẫu cảnh báo vào topic `sandbox`. Kiểm tra tại http://localhost:8085")

    if args.write_pg:
        pg_cfg = get_pg_config_from_env()
        write_predictions_to_pg(predictions_df, pg_cfg)
        write_alerts_to_pg(alerts_df, pg_cfg)
        print("[OK] Đã ghi idempotent vào PostgreSQL (predictions & flood_alerts).")

    spark.stop()


if __name__ == "__main__":
    main()