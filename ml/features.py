from pathlib import Path
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType

from ml.config import (
    LEAKAGE_COLS,
    SEED,
    TEST_START_YEAR,
    TIMEZONE,
    TRAIN_END_YEAR,
    VAL_END_YEAR,
    VAL_START_YEAR,
)

import os

def create_local_spark(app_name: str = "flood-ml-local") -> SparkSession:
    """
    - Chạy bằng `python -m ...` (laptop TV3): chế độ local, 4 GB, UTC.
    - Chạy bằng `spark-submit` (cụm Docker): KHÔNG đặt gì, dùng spark-defaults.conf của cụm.
      (spark-submit đặt biến PYSPARK_GATEWAY_PORT cho tiến trình Python; lúc này JVM đã chạy
       nên master/driver.memory đặt trong code cũng không còn tác dụng.)
    """
    builder = SparkSession.builder.appName(app_name)
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        builder = (
            builder.master("local[*]")
                   .config("spark.sql.session.timeZone", TIMEZONE)
                   .config("spark.sql.shuffle.partitions", "16")
                   .config("spark.driver.memory", "4g")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def detect_csv_separator(csv_path: Path) -> str:
    with open(csv_path, "r", encoding="utf-8") as f:
        header = f.readline()
    return ";" if header.count(";") > header.count(",") else ","


def load_raw_csv(spark: SparkSession, csv_path: Path) -> DataFrame:
    sep = detect_csv_separator(csv_path)
    df = (
        spark.read
        .option("header", True)
        .option("sep", sep)
        .option("inferSchema", True)
        .csv(str(csv_path))
    )

    # Loại bỏ cột rò rỉ nhãn ngay tại bước đọc
    cols_to_drop = [c for c in LEAKAGE_COLS if c in df.columns]
    if cols_to_drop:
        df = df.drop(*cols_to_drop)

    # Chuẩn hóa event_time về TIMESTAMP UTC (hỗ trợ cả yyyy-MM-dd và M/d/yyyy)
    date_str = F.col("date").cast("string")
    parsed_date = F.coalesce(
        F.to_date(date_str, "yyyy-MM-dd"),
        F.to_date(date_str, "M/d/yyyy"),
    )

    df = (
        df.withColumn("event_time", F.to_timestamp(parsed_date))
          .withColumn("rainfall_mm", F.col("rainfall_mm").cast(DoubleType()))
          .withColumn("river_level_m", F.col("river_level_m").cast(DoubleType()))
          .withColumn("soil_moisture_percent", F.col("soil_moisture_percent").cast(DoubleType()))
          .withColumn("monsoon_season", F.col("monsoon_season").cast(IntegerType()))
          .withColumn("flood_event_occurred", F.col("flood_event_occurred").cast(IntegerType()))
          # Khi chạy thử trên raw (chưa có tầng Silver), coi river_level_m là đầu vào sạch
          .withColumn("level_input", F.col("river_level_m"))
    )
    return df


def build_features_and_targets(
    df: DataFrame,
    level_input_col: str = "level_input",
    target_level_col: str = "river_level_m",
    forecast_noise_pct: float = 0.0,
) -> DataFrame:
    """
    Tạo đặc trưng tại ngày t và nhãn mục tiêu tại ngày t+1.
    - level_input_col: cột mực nước dùng làm ĐẦU VÀO (river_level_m / level_filtered / level_noisy)
    - target_level_col: cột mực nước THẬT dùng làm NHÃN đánh giá (luôn là river_level_m)
    - forecast_noise_pct: ví dụ 0.2 để cộng nhiễu sai số dự báo mưa ±20% (nếu chưa có cột rainfall_forecast_next)
    """
    w_order = Window.partitionBy("station_id").orderBy("event_time")
    w_3d = w_order.rowsBetween(-2, 0)
    w_7d = w_order.rowsBetween(-6, 0)

    feat_df = (
        df.withColumn("level_t", F.col(level_input_col).cast(DoubleType()))
          .withColumn("level_lag_1", F.lag("level_t", 1).over(w_order))
          .withColumn("rain_lag_1", F.lag("rainfall_mm", 1).over(w_order))
          .withColumn("rain_lag_2", F.lag("rainfall_mm", 2).over(w_order))
          .withColumn("rain_sum_3d", F.sum("rainfall_mm").over(w_3d))
          .withColumn("rain_sum_7d", F.sum("rainfall_mm").over(w_7d))
          .withColumn("month", F.month("event_time").cast(IntegerType()))
          # Kiểm tra đủ cửa sổ 7 ngày liên tiếp (tránh các ngày đầu năm 2000 bị thiếu lịch sử)
          .withColumn("_hist_count_7d", F.count("rainfall_mm").over(w_7d))
          # Nhãn ngày t+1
          .withColumn("target_event_time", F.lead("event_time", 1).over(w_order))
          .withColumn("target_level_next", F.lead(target_level_col, 1).over(w_order).cast(DoubleType()))
          .withColumn("target_flood_next", F.lead("flood_event_occurred", 1).over(w_order).cast(IntegerType()))
          .withColumn("flood_today", F.col("flood_event_occurred").cast(IntegerType()))
    )

    # Tạo rainfall_forecast_next nếu nguồn dữ liệu chưa có sẵn (ví dụ khi đọc trực tiếp từ raw)
    if "rainfall_forecast_next" not in feat_df.columns:
        next_rain = F.lead("rainfall_mm", 1).over(w_order)
        if forecast_noise_pct > 0.0:
            # Nhiễu đồng đều trong [-p, +p] quanh lượng mưa thật ngày t+1, cố định seed=42
            noise_factor = 1.0 + (F.rand(SEED) * 2.0 - 1.0) * F.lit(forecast_noise_pct)
            feat_df = feat_df.withColumn(
                "rainfall_forecast_next",
                F.greatest(F.lit(0.0), next_rain * noise_factor),
            )
        else:
            feat_df = feat_df.withColumn("rainfall_forecast_next", next_rain)

    # Chỉ giữ các cặp ngày liên tiếp đúng 1 ngày (target_event_time - event_time == 1 ngày)
    # và đủ cửa sổ 7 ngày lịch sử
    feat_df = (
        feat_df.filter(F.col("_hist_count_7d") == 7)
               .filter(F.datediff(F.col("target_event_time"), F.col("event_time")) == 1)
               .filter(F.col("target_level_next").isNotNull())
               .filter(F.col("target_flood_next").isNotNull())
               .withColumn("target_year", F.year("target_event_time"))
               .withColumn("target_month", F.month("target_event_time"))
               .drop("_hist_count_7d")
    )

    return feat_df


def split_temporal(df: DataFrame):
    """Chia tập theo năm của ngày được dự báo (target_event_time), không chia ngẫu nhiên."""
    train_df = df.filter(F.col("target_year") <= TRAIN_END_YEAR)
    val_df = df.filter(
        (F.col("target_year") >= VAL_START_YEAR) & (F.col("target_year") <= VAL_END_YEAR)
    )
    test_df = df.filter(F.col("target_year") >= TEST_START_YEAR)
    return train_df, val_df, test_df