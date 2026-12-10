"""Tầng Silver (TV1 + hàm Kalman của TV2, CONTRACT mục 7).

Đọc Parquet tầng Bronze theo luồng, lọc Kalman theo từng trạm bằng applyInPandasWithState
(trạng thái 50 trạm lưu trong checkpoint), rồi mỗi micro-batch:
  1. gắn basin từ bảng stations,
  2. ghi Parquet silver/ (partition theo basin),
  3. ghi bảng sensor_readings (INSERT ... ON CONFLICT DO NOTHING, idempotent),
  4. ghi pipeline_metrics (stage = 'silver').
Bản tin trùng (Producer chạy lại, Bronze ghi lại) bị hàm Kalman bỏ qua theo event_time.

Chạy (từ thư mục gốc trong container để import được package common):
  docker exec -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit
      --conf spark.sql.shuffle.partitions=10 streaming/silver.py --topic sandbox --available-now
"""
import argparse
import math
import os
import time

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F

from common.kalman import STATE_DDL, KalmanConfig, make_stateful_fn, output_schema
from common.spark_utils import ship_common_package
from streaming.bronze import BRONZE_DDL

LAKE = "/opt/app/data/lake"
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"   # ISO 8601 kèm múi giờ, PostgreSQL đọc trực tiếp

# Cột đưa vào Kalman: đủ cột của bản tin để tầng Gold dùng lại
KALMAN_IN = ["message_id", "station_id", "event_time", "sent_at", "rainfall_mm",
             "rainfall_forecast_next", "soil_moisture_percent", "monsoon_season", "water_level_m"]

PG_COLS = ["station_id", "event_time", "rainfall_mm", "level_raw", "level_filtered",
           "innovation", "fault_flag", "fault_reason", "sent_at"]
INSERT_SQL = (f"INSERT INTO sensor_readings ({', '.join(PG_COLS)}) VALUES %s "
              "ON CONFLICT (station_id, event_time) DO NOTHING")


def pg_conf():
    return dict(host="postgres", port=5432, dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])


def load_stations(spark, conf):
    url = f"jdbc:postgresql://{conf['host']}:{conf['port']}/{conf['dbname']}"
    df = (spark.read.format("jdbc").option("url", url).option("dbtable", "stations")
          .option("user", conf["user"]).option("password", conf["password"])
          .option("driver", "org.postgresql.Driver").load()
          .select("station_id", "basin").cache())
    assert df.count() > 0, "Bảng stations rỗng: chạy 03_seed_stations.sql trước"
    return df


def make_partition_writer(conf):
    """Chạy trên executor: mỗi partition mở 1 kết nối, ghi theo lô."""
    def write_partition(rows):
        data = [tuple(None if isinstance(v, float) and math.isnan(v) else v for v in r)
                for r in rows]
        if not data:
            return
        conn = psycopg2.connect(**conf)
        try:
            with conn, conn.cursor() as cur:          # with conn: tự commit khi thành công
                execute_values(cur, INSERT_SQL, data, page_size=1000)
        finally:
            conn.close()
    return write_partition


def write_metrics(conf, batch_id, records, rps, latency_ms, stage="silver"):
    conn = psycopg2.connect(**conf)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("INSERT INTO pipeline_metrics "
                        "(batch_id, stage, records, throughput_rps, latency_ms, measured_at) "
                        "VALUES (%s, %s, %s, %s, %s, now())",
                        (batch_id, stage, records, rps, latency_ms))
    finally:
        conn.close()


def make_batch_handler(out_dir, stations, conf, gold = None):
    write_partition = make_partition_writer(conf)

    def handle(batch, batch_id):
        t0 = time.time()
        batch = batch.persist()        # tránh tính lại phép Kalman cho mỗi lần ghi
        n = batch.count()
        if n == 0:                     # cả lô là bản tin trùng / đã xử lý
            batch.unpersist()
            return
        df = batch.join(F.broadcast(stations), "station_id", "left")

        # 1) Parquet tầng Silver, partition theo lưu vực
        (df.repartition("basin").write.mode("append")
           .partitionBy("basin").parquet(out_dir))

        # 2) PostgreSQL, idempotent
        (df.select("station_id",
                   F.date_format("event_time", TS_FMT).alias("event_time"),
                   "rainfall_mm",
                   F.col("water_level_m").alias("level_raw"),
                   "level_filtered", "innovation", "fault_flag",
                   F.expr("nullif(fault_reason, '')").alias("fault_reason"),
                   F.date_format("sent_at", TS_FMT).alias("sent_at"))
           .foreachPartition(write_partition))

        # 3) Số liệu đo
        latency = df.select(F.avg(F.unix_millis(F.current_timestamp())
                                  - F.unix_millis("sent_at"))).first()[0]
        flags = batch.filter("fault_flag = 1").count()
        elapsed = time.time() - t0
        write_metrics(conf, batch_id, n, n / elapsed if elapsed > 0 else None, latency)
        print(f"[silver] batch {batch_id}: {n} dòng, {flags} cờ lỗi, "
              f"{elapsed:.1f} s, trễ TB {latency:.0f} ms")
        if gold is not None:
            gold(df, batch_id)
        batch.unpersist()
    return handle


def start_silver(spark, topic="sensor-raw", trigger="10 seconds", available_now=False, gold = None):
    """Khởi động truy vấn Silver trên SparkSession có sẵn; trả về StreamingQuery."""
    root = LAKE if topic == "sensor-raw" else os.path.join(LAKE, f"_{topic}")
    bronze_dir = os.path.join(root, "bronze")
    silver_dir = os.path.join(root, "silver")
    ckpt = os.path.join(LAKE, "_checkpoints", f"silver_{topic}")
    os.makedirs(bronze_dir, exist_ok=True)       # Bronze chưa ghi lô nào thì thư mục chưa có

    ship_common_package(spark)                   # gửi package common/ cho executor
    conf = pg_conf()
    stations = load_stations(spark, conf)
    cfg = KalmanConfig.from_json()               # /opt/app/common/kalman_params.json

    bronze = spark.readStream.schema(BRONZE_DDL).parquet(bronze_dir).select(*KALMAN_IN)
    out_schema = output_schema(bronze.schema)
    silver = bronze.groupBy("station_id").applyInPandasWithState(
        make_stateful_fn(cfg, out_schema.fieldNames()),
        outputStructType=out_schema, stateStructType=STATE_DDL,
        outputMode="append", timeoutConf="NoTimeout")

    writer = (silver.writeStream
              .queryName(f"silver_{topic}")
              .foreachBatch(make_batch_handler(silver_dir, stations, conf, gold))
              .option("checkpointLocation", ckpt))
    writer = (writer.trigger(availableNow=True) if available_now
              else writer.trigger(processingTime=trigger))
    query = writer.start()
    print(f"[silver] {bronze_dir} -> {silver_dir} | checkpoint {ckpt}")
    return query


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="sensor-raw")
    ap.add_argument("--trigger", default="10 seconds")
    ap.add_argument("--available-now", action="store_true",
                    help="xử lý hết dữ liệu Bronze đang có rồi dừng (kiểm thử)")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"silver-{args.topic}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    assert spark.conf.get("spark.master").startswith("spark://"), "Phải chạy trên cụm"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC", "Kalman cần UTC"
    start_silver(spark, args.topic, args.trigger, args.available_now).awaitTermination()

if __name__ == "__main__":
    main()