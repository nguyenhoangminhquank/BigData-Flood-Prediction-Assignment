"""Kalman filter dạng Structured Streaming (applyInPandasWithState) — mẫu để TV1 nhúng.

Hai nguồn dữ liệu:
  --source kafka : đọc topic sensor-raw (bản tin JSON theo CONTRACT mục 3)
  --source file  : đọc các file Parquet nhỏ trong data/noisy/stream_input/, cắt từ
                   data/noisy/v1/readings.parquet (giả lập luồng, không cần Kafka; dùng để kiểm thử)

Ví dụ:
  # chuẩn bị luồng giả lập: 5 trạm, 2022–2024, mỗi file 30 ngày
  docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_stream.py \\
      --prepare --stations 5 --days-per-file 30
  # chạy hết các file rồi dừng (AvailableNow) và so khớp với kết quả batch
  docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_stream.py \\
      --source file --fresh --available-now --verify
  # đọc Kafka liên tục (Ctrl+C để dừng)
  docker exec -it spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_stream.py --source kafka

Đầu ra: data/lake/silver_stream/ (Parquet, partition theo basin); checkpoint ở
data/lake/_checkpoints/tv2-kalman-stream-<source>/ (chứa offset + trạng thái Kalman từng trạm).
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd  # noqa: E402
from pyspark.sql import SparkSession, functions as F, types as T  # noqa: E402

from common.kalman import STATE_DDL, KalmanConfig, filter_station, make_stateful_fn, output_schema  # noqa: E402
from common.spark_utils import data_dir, read_noisy, read_station_basins, ship_common_package  # noqa: E402

# Schema bản tin sensor-raw (CONTRACT mục 3)
SENSOR_RAW_SCHEMA = T.StructType([
    T.StructField("message_id", T.StringType()),
    T.StructField("schema_version", T.IntegerType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("sent_at", T.StringType()),
    T.StructField("rainfall_mm", T.DoubleType()),
    T.StructField("rainfall_forecast_next", T.DoubleType()),
    T.StructField("soil_moisture_percent", T.DoubleType()),
    T.StructField("monsoon_season", T.IntegerType()),
    T.StructField("water_level_m", T.DoubleType()),
])
KALMAN_INPUT = T.StructType([
    T.StructField("message_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("rainfall_mm", T.DoubleType()),
    T.StructField("water_level_m", T.DoubleType()),
])


def prepare_file_stream(spark, base, n_stations, days_per_file, start_year):
    src = read_noisy(spark, "readings")
    stations = sorted(r.station_id for r in src.select("station_id").distinct().collect())[:n_stations]
    pdf = (src.filter(F.col("station_id").isin(stations) & (F.year("event_time") >= start_year))
           .select(*KALMAN_INPUT.fieldNames()).toPandas().sort_values(["event_time", "station_id"]))
    # Spark trả về thời gian "naive" theo múi giờ phiên (UTC) -> gắn UTC, ghi độ chính xác micro giây
    pdf["event_time"] = pd.to_datetime(pdf["event_time"]).dt.tz_localize("UTC")
    out = os.path.join(base, "noisy", "stream_input")
    shutil.rmtree(out, ignore_errors=True)
    os.makedirs(out)
    days = sorted(pdf.event_time.unique())
    for i in range(0, len(days), days_per_file):
        chunk = pdf[pdf.event_time.isin(days[i:i + days_per_file])]
        chunk.to_parquet(os.path.join(out, f"part-{i // days_per_file:05d}.parquet"), index=False,
                         coerce_timestamps="us", allow_truncated_timestamps=True)
    print(f"[stream] Đã tạo {len(range(0, len(days), days_per_file))} file trong {out} "
          f"({len(stations)} trạm, {len(days)} ngày)")


def read_source(spark, args, base):
    if args.source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", args.topic)
               .option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", args.max_offsets)
               .load())
        parsed = raw.select(F.from_json(F.col("value").cast("string"), SENSOR_RAW_SCHEMA).alias("m")).select("m.*")
        return parsed.select("message_id", "station_id",
                             F.to_timestamp("event_time").alias("event_time"),
                             "rainfall_mm", "water_level_m")
    return (spark.readStream.schema(KALMAN_INPUT).option("maxFilesPerTrigger", 1)
            .parquet(os.path.join(base, "noisy", "stream_input")))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["file", "kafka"], default="file")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--max-offsets", type=int, default=5000)
    ap.add_argument("--prepare", action="store_true")
    ap.add_argument("--stations", type=int, default=5)
    ap.add_argument("--days-per-file", type=int, default=30)
    ap.add_argument("--start-year", type=int, default=2022)
    ap.add_argument("--available-now", action="store_true", help="xử lý hết dữ liệu hiện có rồi dừng")
    ap.add_argument("--verify", action="store_true", help="so khớp kết quả streaming với batch")
    ap.add_argument("--fresh", action="store_true", help="xóa checkpoint + đầu ra cũ trước khi chạy")
    ap.add_argument("--topic", default="sensor-raw")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName(f"tv2-kalman-stream-{args.source}")
             .config("spark.sql.session.timeZone", "UTC")  # CONTRACT mục 1: thời gian theo UTC
             .config("spark.sql.shuffle.partitions", "5").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_common_package(spark)
    base = data_dir()

    if args.prepare:
        prepare_file_stream(spark, base, args.stations, args.days_per_file, args.start_year)
        spark.stop()
        return

    cfg = KalmanConfig.from_json()
    out_path = os.path.join(base, "lake", "silver_stream")
    ckpt = os.path.join(base, "lake", "_checkpoints", f"tv2-kalman-stream-{args.source}")
    if args.fresh:
        shutil.rmtree(out_path, ignore_errors=True)
        shutil.rmtree(ckpt, ignore_errors=True)

    stations = read_station_basins(spark)

    stream = read_source(spark, args, base)
    out_schema = output_schema(KALMAN_INPUT)
    filtered = stream.groupBy("station_id").applyInPandasWithState(
        make_stateful_fn(cfg, out_schema.fieldNames()),
        outputStructType=out_schema, stateStructType=STATE_DDL,
        outputMode="append", timeoutConf="NoTimeout")

    def sink(batch_df, batch_id):
        n = batch_df.count()
        if n == 0:
            return
        (batch_df.join(F.broadcast(stations), "station_id", "left")
         .write.mode("append").partitionBy("basin").parquet(out_path))
        flags = batch_df.filter("fault_flag = 1").count()
        print(f"[stream] batch {batch_id}: {n} dòng, {flags} cờ lỗi")

    writer = filtered.writeStream.foreachBatch(sink).option("checkpointLocation", ckpt)
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="5 seconds")
    q = writer.start()
    q.awaitTermination()

    if args.verify:
        # Batch trên đúng dữ liệu đó, bắt đầu từ trạng thái ban đầu → phải trùng khớp từng dòng
        src = spark.read.schema(KALMAN_INPUT).parquet(os.path.join(base, "noisy", "stream_input")).toPandas()
        batch = (pd.concat([filter_station(g, cfg)[0] for _, g in src.groupby("station_id")])
                 .set_index("message_id").sort_index())
        st = spark.read.parquet(out_path).toPandas().set_index("message_id").sort_index()
        assert len(st) == len(batch), f"Số dòng khác nhau: stream={len(st)}, batch={len(batch)}"
        diff = (st["level_filtered"] - batch["level_filtered"]).abs().max()
        same_flag = (st["fault_flag"].values == batch.loc[st.index, "fault_flag"].values).all()
        print(f"[stream] So khớp với batch: {len(st)} dòng, |Δ level_filtered| max = {diff:.2e}, "
              f"fault_flag trùng khớp = {same_flag}")
        assert diff < 1e-9 and same_flag, "Kết quả streaming khác batch"
        print("[stream] OK: streaming (applyInPandasWithState) cho kết quả trùng với batch")
    spark.stop()


if __name__ == "__main__":
    main()
