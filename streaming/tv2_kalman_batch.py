"""Chạy Kalman filter dạng batch (applyInPandas) trên toàn bộ dữ liệu nhiễu + chấm điểm.

    docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_batch.py

Đầu vào : data/noisy/v1/readings.parquet, data/noisy/v1/ground_truth.parquet (TV1),
          common/kalman_params.json, data/raw/stations_clean.csv (lấy basin để partition)
Đầu ra  : data/lake/silver_batch/              dữ liệu đã lọc + cờ lỗi (Parquet, partition theo basin)
                                               — cùng cột với tầng Silver của pipeline streaming
          data/reports/kalman/rmse_by_fault.csv  RMSE thô / sau lọc theo tập và loại lỗi
          data/reports/kalman/detection.csv      Precision / Recall / F1 / FAR theo tập (theo ngày)
          data/reports/kalman/detection_by_type.csv  tỷ lệ ngày được gắn cờ theo loại lỗi
          data/reports/kalman/events.csv         phát hiện theo đợt lỗi: tỷ lệ đợt bắt được, độ trễ

Đây cũng là ví dụ mẫu để TV1 nhúng hàm vào pipeline batch:
    cfg = KalmanConfig.from_json("/opt/app/common/kalman_params.json")
    out = df.groupBy("station_id").applyInPandas(make_batch_fn(cfg), schema=output_schema(df.schema))
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, Window, functions as F  # noqa: E402

from common.kalman import KalmanConfig, make_batch_fn, output_schema  # noqa: E402
from common.kalman_fit import FAULT_POSITIVE  # noqa: E402
from common.spark_utils import data_dir, read_noisy, read_station_basins, ship_common_package  # noqa: E402


def split_col(c="event_time"):
    y = F.year(c)
    return F.when(y <= 2018, "train").when(y <= 2021, "val").otherwise("test")


def rmse_expr(pred, true):
    return F.sqrt(F.avg(F.pow(F.col(pred) - F.col(true), 2)))


def main() -> None:
    spark = (SparkSession.builder.appName("tv2-kalman-batch")
             .config("spark.sql.session.timeZone", "UTC")  # CONTRACT mục 1: thời gian theo UTC
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_common_package(spark)
    base = data_dir()
    rep = os.path.join(base, "reports", "kalman")
    os.makedirs(rep, exist_ok=True)

    cfg = KalmanConfig.from_json()
    readings = read_noisy(spark, "readings").join(F.broadcast(read_station_basins(spark)), "station_id", "left")
    inp = readings.select("message_id", "station_id", "basin", "event_time", "rainfall_mm", "water_level_m")

    silver = (inp.groupBy("station_id")
              .applyInPandas(make_batch_fn(cfg), schema=output_schema(inp.schema))).cache()
    out_path = os.path.join(base, "lake", "silver_batch")
    silver.write.mode("overwrite").partitionBy("basin").parquet(out_path)
    print(f"[kalman] Đã ghi {out_path}: {silver.count():,} dòng")

    # ------------------------- chấm điểm -------------------------
    gt = read_noisy(spark, "ground_truth").select("message_id", "level_true", "fault_type", "fault_id")
    ev = silver.join(gt, "message_id").withColumn("split", split_col()).cache()
    positive = F.col("fault_type").isin(*FAULT_POSITIVE)

    # RMSE theo tập × loại lỗi (+ dòng 'all')
    agg = [F.count("*").alias("days"),
           rmse_expr("water_level_m", "level_true").alias("rmse_raw"),
           rmse_expr("level_filtered", "level_true").alias("rmse_filtered"),
           F.sqrt(F.avg(F.when(F.col("water_level_m").isNotNull(),
                               F.pow(F.col("level_filtered") - F.col("level_true"), 2)))).alias("rmse_filtered_same_days"),
           F.avg("fault_flag").alias("flag_rate")]
    by_type = ev.groupBy("split", "fault_type").agg(*agg)
    overall = ev.groupBy("split").agg(*agg).withColumn("fault_type", F.lit("all"))
    rmse_tab = by_type.unionByName(overall).orderBy("split", "fault_type").toPandas()
    rmse_tab.to_csv(os.path.join(rep, "rmse_by_fault.csv"), index=False)
    print(rmse_tab.round(3).to_string(index=False))

    # Precision / Recall theo ngày
    det = (ev.groupBy("split").agg(
        F.sum((positive & (F.col("fault_flag") == 1)).cast("int")).alias("tp"),
        F.sum((~positive & (F.col("fault_flag") == 1)).cast("int")).alias("fp"),
        F.sum((positive & (F.col("fault_flag") == 0)).cast("int")).alias("fn"),
        F.sum((~positive & (F.col("fault_flag") == 0)).cast("int")).alias("tn"))
        .toPandas().set_index("split").loc[["train", "val", "test"]].reset_index())
    det["precision"] = det.tp / (det.tp + det.fp)
    det["recall"] = det.tp / (det.tp + det.fn)
    det["f1"] = 2 * det.precision * det.recall / (det.precision + det.recall)
    det["false_alarm_rate"] = det.fp / (det.fp + det.tn)
    det.to_csv(os.path.join(rep, "detection.csv"), index=False)
    print(det.round(4).to_string(index=False))

    # lý do gắn cờ theo loại lỗi thật
    by_reason = (ev.groupBy("split", "fault_type").agg(
        F.count("*").alias("days"), F.avg("fault_flag").alias("flag_rate"),
        *[F.avg(F.col("fault_reason").contains(r).cast("int")).alias(f"rate_{r}")
          for r in ("spike", "stuck", "drift", "dropout")])
        .orderBy("split", "fault_type").toPandas())
    by_reason.to_csv(os.path.join(rep, "detection_by_type.csv"), index=False)

    # theo đợt lỗi
    w = Window.partitionBy("fault_id").orderBy("event_time")
    events = (ev.filter(positive)
              .withColumn("k", F.row_number().over(w) - 1)
              .groupBy("fault_id", "fault_type", "station_id")
              .agg(F.min("event_time").alias("start"), F.count("*").alias("length"),
                   F.max("fault_flag").alias("detected"),
                   F.min(F.when(F.col("fault_flag") == 1, F.col("k"))).alias("delay_days"),
                   F.avg("fault_flag").alias("flagged_share"))
              .withColumn("split", split_col("start")))
    ev_tab = (events.groupBy("split", "fault_type").agg(
        F.count("*").alias("episodes"), F.avg("detected").alias("event_recall"),
        F.avg("delay_days").alias("mean_delay_days"),
        F.expr("percentile_approx(delay_days, 0.5)").alias("median_delay_days"),
        F.avg("length").alias("mean_length_days"), F.avg("flagged_share").alias("mean_flagged_share"))
        .orderBy("split", "fault_type").toPandas())
    ev_tab.to_csv(os.path.join(rep, "events.csv"), index=False)
    print(ev_tab.round(3).to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
