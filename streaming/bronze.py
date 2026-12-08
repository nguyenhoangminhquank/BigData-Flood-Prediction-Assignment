"""
Tầng Bronze (bước 8a, TV1): Kafka -> parse + kiểm tra -> Parquet (hợp lệ / dead-letter) + pipeline_metrics.

Chạy trong container (dừng bằng Ctrl+C):
    docker exec -it spark-master /opt/spark/bin/spark-submit /opt/app/streaming/bronze.py --topic sandbox   # thử
    docker exec -it spark-master /opt/spark/bin/spark-submit /opt/app/streaming/bronze.py                   # thật
"""
import argparse
import os
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

LAKE = "/opt/app/data/lake"

# Schema của bản tin sensor-raw
SENSOR_SCHEMA = StructType([
    StructField("message_id", StringType()),
    StructField("schema_version", IntegerType()),
    StructField("station_id", StringType()),
    StructField("event_time", StringType()),
    StructField("sent_at", StringType()),
    StructField("rainfall_mm", DoubleType()),
    StructField("rainfall_forecast_next", DoubleType()),
    StructField("soil_moisture_percent", DoubleType()),
    StructField("monsoon_season", IntegerType()),
    StructField("water_level_m", DoubleType()),
])

REQUIRED = ["message_id", "schema_version", "station_id", "event_time", "sent_at",
            "rainfall_mm", "soil_moisture_percent", "monsoon_season"]

# Schema Parquet tầng Bronze (khớp bronze.py); khai báo sẵn để chạy được khi Bronze còn rỗng
BRONZE_DDL = ("message_id string, schema_version int, station_id string, "
              "event_time timestamp, sent_at timestamp, rainfall_mm double, "
              "rainfall_forecast_next double, soil_moisture_percent double, "
              "monsoon_season int, water_level_m double, kafka_partition int, "
              "kafka_offset long, kafka_timestamp timestamp, ingested_at timestamp, "
              "ingest_date date")


def parse_and_validate(raw):
    """Thêm cột dữ liệu đã parse và cột error_reason (chuỗi rỗng = hợp lệ)."""
    df = (raw.withColumn("j", F.from_json("raw_value", SENSOR_SCHEMA))
             .select("*", "j.*").drop("j")
             .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
             .withColumn("sent_ts", F.to_timestamp("sent_at", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")))

    checks = [F.when(F.col(c).isNull(), F.lit(f"thieu {c}")) for c in REQUIRED] + [
        F.when(F.col("schema_version") != 1, F.lit("schema_version khac 1")),
        F.when(F.col("event_time").isNotNull() & F.col("event_ts").isNull(), F.lit("event_time sai dinh dang")),
        F.when(F.col("sent_at").isNotNull() & F.col("sent_ts").isNull(), F.lit("sent_at sai dinh dang")),
        F.when(F.col("rainfall_mm") < 0, F.lit("rainfall_mm am")),
        F.when(F.col("water_level_m") < 0, F.lit("water_level_m am")),
        F.when(~F.col("monsoon_season").isin(0, 1), F.lit("monsoon_season khac 0/1")),
        F.when(F.col("kafka_key").isNull() | (F.col("kafka_key") != F.col("station_id")), F.lit("key khac station_id")),
    ]
    return df.withColumn("error_reason", F.concat_ws("; ", *checks))   # concat_ws bỏ qua giá trị null


def write_metrics(spark, batch_id, records, seconds, latency_ms):
    """Ghi 1 dòng vào bảng pipeline_metrics (CONTRACT mục 8.1)."""
    row = [(int(batch_id), "bronze", int(records),
            float(records / seconds) if seconds > 0 else 0.0,
            float(latency_ms) if latency_ms is not None else None)]
    (spark.createDataFrame(row, "batch_id long, stage string, records long, throughput_rps double, latency_ms double")
          .withColumn("measured_at", F.current_timestamp())
          .write.format("jdbc")
          .option("url", f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}")
          .option("dbtable", "pipeline_metrics")
          .option("user", os.environ["POSTGRES_USER"])
          .option("password", os.environ["POSTGRES_PASSWORD"])
          .option("driver", "org.postgresql.Driver")
          .mode("append").save())


def make_batch_handler(out_dir, dead_dir):
    def handle(batch_df, batch_id):
        t0 = time.time()
        batch_df.persist()
        if batch_df.isEmpty():
            batch_df.unpersist()
            return

        checked = parse_and_validate(batch_df).withColumn("ingested_at", F.current_timestamp())
        checked = checked.withColumn("ingest_date", F.to_date("ingested_at")).persist()

        valid = (checked.filter(F.col("error_reason") == "")
                 .select("message_id", "schema_version", "station_id",
                         F.col("event_ts").alias("event_time"), F.col("sent_ts").alias("sent_at"),
                         "rainfall_mm", "rainfall_forecast_next", "soil_moisture_percent",
                         "monsoon_season", "water_level_m",
                         "kafka_partition", "kafka_offset", "kafka_timestamp", "ingested_at", "ingest_date"))
        dead = (checked.filter(F.col("error_reason") != "")
                .select("kafka_key", "raw_value", "error_reason",
                        "kafka_partition", "kafka_offset", "kafka_timestamp", "ingested_at", "ingest_date"))

        valid.coalesce(1).write.mode("append").partitionBy("ingest_date").parquet(out_dir)
        dead.coalesce(1).write.mode("append").partitionBy("ingest_date").parquet(dead_dir)

        stats = valid.agg(F.count("*").alias("n"),
                          F.avg(F.unix_millis("ingested_at") - F.unix_millis("sent_at")).alias("lat")).first()
        n_dead = dead.count()
        seconds = time.time() - t0
        write_metrics(batch_df.sparkSession, batch_id, stats["n"], seconds, stats["lat"])
        print(f"[bronze] batch {batch_id}: hợp lệ {stats['n']}, dead-letter {n_dead}, "
              f"{seconds:.1f}s, độ trễ TB {stats['lat'] or 0:.0f} ms")

        checked.unpersist()
        batch_df.unpersist()
    return handle


def start_bronze(spark, topic="sensor-raw", trigger="10 seconds"):
    """Khởi động truy vấn Bronze trên SparkSession có sẵn; trả về StreamingQuery."""
    # Topic thử nghiệm ghi ra thư mục riêng để không lẫn với dữ liệu thật
    root = LAKE if topic == "sensor-raw" else f"{LAKE}/_{topic}"
    out_dir, dead_dir = f"{root}/bronze", f"{root}/bronze_deadletter"
    checkpoint = f"{LAKE}/_checkpoints/bronze_{topic}"

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")      # chỉ có tác dụng lần chạy đầu (chưa có checkpoint)
           .option("maxOffsetsPerTrigger", 10000)      # tối đa 10.000 bản tin mỗi micro-batch
           .option("failOnDataLoss", "false")          # Kafka bị xóa (docker compose down) không làm job dừng
           .load()
           .select(F.col("key").cast("string").alias("kafka_key"),
                   F.col("value").cast("string").alias("raw_value"),
                   F.col("partition").alias("kafka_partition"),
                   F.col("offset").alias("kafka_offset"),
                   F.col("timestamp").alias("kafka_timestamp")))

    query = (raw.writeStream
             .queryName(f"bronze_{topic}")
             .foreachBatch(make_batch_handler(out_dir, dead_dir))
             .option("checkpointLocation", checkpoint)
             .trigger(processingTime=trigger)
             .start())
    print(f"Bronze đang chạy: topic={topic} -> {out_dir} | dead-letter -> {dead_dir} | checkpoint -> {checkpoint}")
    return query


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="sensor-raw")
    ap.add_argument("--trigger", default="10 seconds")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"bronze-{args.topic}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    assert spark.sparkContext.master.startswith("spark://"), spark.sparkContext.master
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    start_bronze(spark, args.topic, args.trigger).awaitTermination()

if __name__ == "__main__":
    main()