"""Giai đoạn 1 (TV2): đọc CSV gốc bằng PySpark, làm sạch, lưu Parquet + bảng trạm.

Chạy trong container (CONTRACT mục 2.4):
    docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_clean_dataset.py

Đầu vào : data/raw/station_daily_data_full.csv
          Chấp nhận cả hai dạng file đang lưu hành trong nhóm:
            - bản gốc: phân cách ",", ngày "yyyy-MM-dd", tọa độ có dấu thập phân;
            - bản đã qua Excel: phân cách ";", ngày "M/d/yyyy", tọa độ mất dấu
              thập phân (254.401 -> 25.4401; 1.030.756 -> 103.0756), số thập phân
              có thể dùng dấu phẩy.
Đầu ra  : data/lake/clean/station_daily/   Parquet, partition theo basin
          data/raw/stations_clean.csv       50 trạm (khớp bảng `stations` của PostgreSQL)
          data/eda/*.csv                    bảng thống kê cho notebook EDA
          data/eda/quality_report.json      kết quả kiểm tra chất lượng
"""
from __future__ import annotations

import csv
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, functions as F, types as T  # noqa: E402

from common.spark_utils import data_dir  # noqa: E402

RAW_COLUMNS = [
    "station_id", "station_name", "basin", "country", "latitude", "longitude",
    "date", "year", "month", "day", "day_of_year", "rainfall_mm", "river_level_m",
    "soil_moisture_percent", "temperature_celsius", "flood_risk_score",
    "flood_event_occurred", "severity_level", "season", "monsoon_season",
    "data_quality_score",
]
DOUBLE_COLS = ["rainfall_mm", "river_level_m", "soil_moisture_percent",
               "temperature_celsius", "flood_risk_score", "data_quality_score"]
INT_COLS = ["year", "month", "day", "day_of_year", "flood_event_occurred", "monsoon_season"]

# Quốc gia đúng của các trạm bị gán sai (dữ liệu gốc ghi cả lưu vực Mekong là
# "Vietnam"; Mae Sam Laep nằm phía Thái Lan của sông Salween).
COUNTRY_FIX = {
    "Chiang Saen": "Thailand",
    "Luang Prabang": "Laos",
    "Vientiane": "Laos",
    "Phnom Penh": "Cambodia",
    "Chau Doc": "Vietnam",
    "Mae Sam Laep": "Thailand",
}

# Khung tọa độ hợp lý cho 10 lưu vực (kiểm tra sau khi sửa).
LAT_RANGE = (5.0, 40.0)
LON_RANGE = (55.0, 125.0)


def detect_delimiter(path: str) -> str:
    with open(path, "r", encoding="utf-8-sig") as fh:
        header = fh.readline()
    return ";" if header.count(";") > header.count(",") else ","


def fix_coordinate(col: str, max_abs: float):
    """Bỏ mọi dấu phân cách rồi chia 10 cho tới khi |giá trị| <= max_abs.

    Cách này cho cùng kết quả với cả "25.4401", "25,4401", "254.401" hay "254401",
    vì chỉ dựa vào độ lớn chứ không dựa vào vị trí dấu. Đúng với mọi trạm trong
    dữ liệu (|vĩ độ| >= 10, kinh độ >= 18); được kiểm tra lại bằng khung tọa độ.
    """
    digits = F.regexp_replace(F.col(col), r"[^0-9\-]", "").cast("double")
    expr = digits
    # tối đa 8 lần chia là đủ cho 4–6 chữ số thập phân bị mất
    for _ in range(8):
        expr = F.when(F.abs(expr) > max_abs, expr / 10.0).otherwise(expr)
    return expr


def normalize_decimal(col: str):
    """'1.775,72' -> 1775.72 ; '4,55' -> 4.55 ; '4.55' -> 4.55."""
    c = F.trim(F.col(col))
    both = c.contains(",") & c.contains(".")
    only_comma = c.contains(",") & ~c.contains(".")
    out = (F.when(both, F.regexp_replace(F.regexp_replace(c, r"\.", ""), ",", "."))
            .when(only_comma, F.regexp_replace(c, ",", "."))
            .otherwise(c))
    return out.cast("double")


def main() -> None:
    spark = (SparkSession.builder.appName("tv2-clean-dataset")
             .config("spark.sql.session.timeZone", "UTC")  # CONTRACT mục 1: thời gian theo UTC
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    base = data_dir()
    src = os.path.join(base, "raw", "station_daily_data_full.csv")
    out_parquet = os.path.join(base, "lake", "clean", "station_daily")
    out_eda = os.path.join(base, "eda")
    os.makedirs(out_eda, exist_ok=True)

    sep = detect_delimiter(src)
    print(f"[clean] Đọc {src} (phân cách '{sep}')")

    # Schema khai báo bằng tay: đọc toàn bộ dạng chuỗi rồi tự chuẩn hóa, để
    # không phụ thuộc vào locale của file (dấu phẩy / dấu chấm thập phân).
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in RAW_COLUMNS])
    raw = (spark.read.option("header", True).option("sep", sep)
           .option("encoding", "UTF-8").schema(schema).csv(src))

    df = raw
    for c in DOUBLE_COLS:
        df = df.withColumn(c, normalize_decimal(c))
    for c in INT_COLS:
        df = df.withColumn(c, normalize_decimal(c).cast("int"))

    # Ngày: ưu tiên dựng từ year/month/day (không mơ hồ), đối chiếu với cột date.
    parsed_str = F.coalesce(
        F.to_date(F.col("date"), "M/d/yyyy"),
        F.to_date(F.col("date"), "yyyy-MM-dd"),
    )
    df = (df.withColumn("date_from_parts", F.make_date("year", "month", "day"))
            .withColumn("date_from_str", parsed_str)
            .withColumn("date", F.coalesce("date_from_parts", "date_from_str")))

    df = (df.withColumn("lat", fix_coordinate("latitude", 90.0))
            .withColumn("lon", fix_coordinate("longitude", 180.0)))

    fix_map = F.create_map(*[F.lit(x) for kv in COUNTRY_FIX.items() for x in kv])
    df = (df.withColumn("country_raw", F.col("country"))
            .withColumn("country", F.coalesce(fix_map[F.col("station_name")], F.col("country"))))

    df = df.withColumn("event_time", F.to_timestamp(F.col("date")))  # 00:00 UTC

    clean = df.select(
        "station_id", "station_name", "basin", "country", "lat", "lon",
        "date", "event_time", "year", "month", "day_of_year",
        "rainfall_mm", "river_level_m", "soil_moisture_percent", "temperature_celsius",
        "monsoon_season", "season", "data_quality_score",
        "flood_event_occurred",
        # hai cột rò rỉ nhãn: giữ lại cho EDA, KHÔNG dùng làm đặc trưng
        "flood_risk_score", "severity_level",
    ).cache()

    # ---------------- Kiểm tra chất lượng ----------------
    n = clean.count()
    checks = {}
    checks["rows"] = n
    checks["stations"] = clean.select("station_id").distinct().count()
    checks["days_per_station"] = (clean.groupBy("station_id").count()
                                  .agg(F.min("count").alias("mn"), F.max("count").alias("mx"))
                                  .first().asDict())
    checks["date_min"], checks["date_max"] = [str(v) for v in clean.agg(F.min("date"), F.max("date")).first()]
    checks["date_str_mismatch"] = df.filter(
        F.col("date_from_str").isNotNull() & (F.col("date_from_str") != F.col("date_from_parts"))).count()
    checks["duplicates_station_date"] = n - clean.select("station_id", "date").distinct().count()
    checks["nulls"] = {c: v for c, v in clean.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in clean.columns]).first().asDict().items() if v}
    checks["coord_out_of_box"] = clean.filter(
        ~F.col("lat").between(*LAT_RANGE) | ~F.col("lon").between(*LON_RANGE)).count()
    checks["negative_rain"] = clean.filter(F.col("rainfall_mm") < 0).count()
    checks["countries_fixed"] = (df.filter(F.col("country") != F.col("country_raw"))
                                 .select("station_name", "country_raw", "country").distinct()
                                 .toPandas().to_dict("records"))
    checks["coords_per_station_unique"] = (clean.groupBy("station_id")
                                           .agg(F.countDistinct("lat", "lon").alias("k"))
                                           .agg(F.max("k")).first()[0])
    print("[clean] Kiểm tra chất lượng:\n" + json.dumps(checks, indent=2, ensure_ascii=False, default=str))

    assert checks["stations"] == 50, "Phải có đúng 50 trạm"
    assert checks["duplicates_station_date"] == 0, "Trùng (trạm, ngày)"
    assert checks["coord_out_of_box"] == 0, "Tọa độ sau khi sửa vẫn nằm ngoài khung châu Á"
    assert not checks["nulls"], f"Còn giá trị null: {checks['nulls']}"

    with open(os.path.join(out_eda, "quality_report.json"), "w", encoding="utf-8") as fh:
        json.dump(checks, fh, indent=2, ensure_ascii=False, default=str)

    # ---------------- Lưu Parquet (partition theo lưu vực) ----------------
    (clean.repartition("basin").write.mode("overwrite")
          .partitionBy("basin").parquet(out_parquet))
    print(f"[clean] Đã ghi {out_parquet}")

    # ---------------- Bảng trạm cho PostgreSQL ----------------
    stations = (clean.groupBy("station_id", "station_name", "basin", "country")
                .agg(F.first("lat").alias("lat"), F.first("lon").alias("lon"),
                     F.avg("data_quality_score").alias("data_quality_mean"))
                .orderBy("station_id").toPandas())
    st_path = os.path.join(base, "raw", "stations_clean.csv")
    with open(st_path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["station_id", "station_name", "basin", "country", "lat", "lon"])
        for r in stations.itertuples(index=False):
            w.writerow([r.station_id, r.station_name, r.basin, r.country,
                        f"{r.lat:.4f}", f"{r.lon:.4f}"])
    print(f"[clean] Đã ghi {st_path} ({len(stations)} trạm)")

    # ---------------- Bảng thống kê cho EDA ----------------
    def save(sdf, name):
        sdf.toPandas().to_csv(os.path.join(out_eda, f"{name}.csv"), index=False)

    agg = [
        F.count("*").alias("n_days"),
        F.avg("rainfall_mm").alias("rain_mean"), F.max("rainfall_mm").alias("rain_max"),
        F.avg("river_level_m").alias("level_mean"), F.stddev("river_level_m").alias("level_std"),
        F.max("river_level_m").alias("level_max"),
        F.avg("soil_moisture_percent").alias("soil_mean"),
        F.avg("flood_event_occurred").alias("flood_rate"),
        F.sum("flood_event_occurred").alias("flood_days"),
        F.avg("data_quality_score").alias("dq_mean"), F.stddev("data_quality_score").alias("dq_std"),
    ]
    save(clean.groupBy("station_id", "station_name", "basin", "country", "lat", "lon")
         .agg(*agg).orderBy("station_id"), "stats_by_station")
    save(clean.groupBy("basin").agg(*agg).orderBy("basin"), "stats_by_basin")
    save(clean.groupBy("month").agg(*agg).orderBy("month"), "stats_by_month")
    save(clean.groupBy("year").agg(*agg).orderBy("year"), "stats_by_year")
    save(clean.groupBy("severity_level", "flood_event_occurred").count()
         .orderBy("severity_level", "flood_event_occurred"), "leakage_severity")
    print(f"[clean] Đã ghi bảng thống kê vào {out_eda}")

    spark.stop()


if __name__ == "__main__":
    main()
