"""Tầng Gold (TV1 + module ml/ & ml_dl/ của TV3, CONTRACT mục 7.1).

Không phải truy vấn streaming riêng: được gọi trong foreachBatch của Silver, ngay sau khi lô
Silver đã ghi xong sensor_readings. Hỗ trợ 2 backend:
  - onnx (mặc định): Deep Learning ONNX (A: BiGRU+Attention; B: ResidualMLP+Emb + TFT)
  - mllib          : Spark MLlib PipelineModel (A: GBT + RF; B: Linear + RF)
"""
import os
import time

from pyspark.sql import Window, functions as F

from ml.inference import (FloodPredictor, compute_gold_features, get_pg_config_from_env,
                          write_alerts_to_kafka, write_alerts_to_pg, write_predictions_to_pg)
from streaming.silver import write_metrics

LAKE = "/opt/app/data/lake"
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
NEW_COLS = ["station_id", "event_time", "basin", "rainfall_mm", "level_filtered",
            "soil_moisture_percent", "rainfall_forecast_next", "monsoon_season"]


def make_gold_step(spark, topic="sensor-raw", alert_topic="flood-alerts", backend="onnx"):
    """Nạp mô hình một lần; trả về hàm run(silver_df, batch_id) để Silver gọi mỗi lô."""
    root = LAKE if topic == "sensor-raw" else os.path.join(LAKE, f"_{topic}")
    out_dir = os.path.join(root, "gold")

    if backend == "onnx":
        from ml_dl.spark_inference import SparkONNXFloodPredictor
        predictor = SparkONNXFloodPredictor()
        model_info = f"ONNX [{predictor.describe()}]"
    elif backend == "mllib":
        predictor = FloodPredictor(scenarios=("A", "B"))
        model_info = f"Spark MLlib (ngưỡng B = {predictor.thresholds['B']:.4f})"
    else:
        raise ValueError(f"backend không hợp lệ: {backend} (chọn 'onnx' hoặc 'mllib')")

    thr_b = predictor.thresholds["B"]
    pg = get_pg_config_from_env()
    jdbc_url = f"jdbc:postgresql://{pg['host']}:{pg['port']}/{pg['dbname']}"
    print(f"[gold] đã nạp {model_info} -> {out_dir} | cảnh báo -> topic {alert_topic}")

    def load_history(lo, hi):
        q = ("(SELECT station_id, event_time, rainfall_mm, level_filtered FROM sensor_readings "
             f"WHERE event_time >= '{lo}' AND event_time <= '{hi}') AS h")
        return (spark.read.format("jdbc").option("url", jdbc_url).option("dbtable", q)
                .option("user", pg["user"]).option("password", pg["password"])
                .option("driver", "org.postgresql.Driver").load())

    def run(silver_df, batch_id):
        t0 = time.time()
        new = silver_df.select(*NEW_COLS).withColumn("is_new", F.lit(True))

        # Lịch sử: từ 6 ngày trước ngày sớm nhất của lô; bỏ các dòng chính là lô mới
        b = new.select(F.date_format(F.expr("min(event_time) - INTERVAL 6 DAYS"), TS_FMT).alias("lo"),
                       F.date_format(F.max("event_time"), TS_FMT).alias("hi")).first()
        hist = (load_history(b["lo"], b["hi"])
                .join(new.select("station_id", "event_time"), ["station_id", "event_time"], "left_anti")
                .withColumn("is_new", F.lit(False)))
        combined = new.unionByName(hist, allowMissingColumns=True)

        ready = None
        if backend == "onnx":
            preds = predictor.predict_from_combined(spark, combined).persist()
        else:
            w_prev = Window.partitionBy("station_id").orderBy("event_time").rowsBetween(-6, -1)
            ready = (compute_gold_features(combined, level_col="level_filtered")
                     .withColumn("n_prev", F.count("*").over(w_prev))
                     .withColumn("first_prev", F.min("event_time").over(w_prev))
                     .filter(F.col("is_new") & (F.col("n_prev") == 6)
                             & (F.datediff("event_time", "first_prev") == 6))
                     .persist())
            preds, _ = predictor.predict(ready)
            preds = preds.persist()

        n = preds.count()
        if n == 0:                              # chưa trạm nào đủ 7 ngày (giai đoạn làm nóng)
            preds.unpersist()
            if ready is not None:
                ready.unpersist()
            print(f"[gold] batch {batch_id}: chưa đủ lịch sử, không dự báo")
            return

        alerts = (preds.filter((F.col("scenario") == "B") & (F.col("flood_prob") >= thr_b))
                  .withColumn("threshold", F.lit(thr_b))
                  .select("station_id", "event_time", "scenario", "flood_prob", "threshold")
                  .persist())
        n_alert = alerts.count()

        (preds.repartition("basin").write.mode("append")
              .partitionBy("basin").parquet(os.path.join(out_dir, "predictions")))
        write_predictions_to_pg(preds, pg)
        if n_alert:
            alerts.coalesce(1).write.mode("append").parquet(os.path.join(out_dir, "alerts"))
            write_alerts_to_pg(alerts, pg)
            write_alerts_to_kafka(alerts, topic=alert_topic)

        latency = silver_df.select(F.avg(F.unix_millis(F.current_timestamp())
                                         - F.unix_millis("sent_at"))).first()[0]
        elapsed = time.time() - t0
        write_metrics(pg, batch_id, n, n / elapsed if elapsed > 0 else None, latency, stage="gold")
        print(f"[gold:{backend}] batch {batch_id}: {n // 2} trạm-ngày ({n} dòng A+B), {n_alert} cảnh báo B, "
              f"{elapsed:.1f} s, trễ TB {latency:.0f} ms")
        alerts.unpersist()
        preds.unpersist()
        if ready is not None:
            ready.unpersist()

    return run