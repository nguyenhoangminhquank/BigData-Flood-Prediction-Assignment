"""Chạy Bronze + Silver trong MỘT ứng dụng Spark: hai truy vấn streaming, mỗi truy vấn một checkpoint.

Một ứng dụng = một driver: tiết kiệm RAM của container spark-master, và đúng quy tắc
"mỗi lúc chỉ một ứng dụng trên cụm" (CONTRACT 2.4).

  docker exec -it -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit
      --conf spark.sql.shuffle.partitions=10 streaming/pipeline.py --topic sandbox
Dừng bằng Ctrl+C (dừng cả hai truy vấn; chạy lại sẽ tiếp tục từ checkpoint).
"""
import argparse

from pyspark.sql import SparkSession

from streaming.bronze import start_bronze
from streaming.silver import start_silver


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="sensor-raw")
    ap.add_argument("--trigger", default="10 seconds")
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"pipeline-{args.topic}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    assert spark.sparkContext.master.startswith("spark://"), spark.sparkContext.master
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "10", \
        "Thêm --conf spark.sql.shuffle.partitions=10 (số này bị khóa trong checkpoint Silver)"

    start_bronze(spark, args.topic, args.trigger)
    start_silver(spark, args.topic, args.trigger)
    spark.streams.awaitAnyTermination()          # dừng khi một truy vấn lỗi hoặc khi Ctrl+C


if __name__ == "__main__":
    main()