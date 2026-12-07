"""Tiện ích nhỏ cho các job Spark của dự án.

`ship_common_package` nén thư mục `common/` thành zip và gửi cho executor bằng
`addPyFile`, để code chạy trong `applyInPandas` / `applyInPandasWithState`
import được `common.kalman`, `common.kalman_fit`... ở cả chế độ local lẫn cụm
standalone (master + worker trong Docker).
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile


def project_root() -> str:
    """Thư mục gốc dự án: /opt/app trong container, thư mục repo khi chạy trên máy."""
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def ensure_on_path() -> str:
    root = project_root()
    if root not in sys.path:
        sys.path.insert(0, root)
    return root


def ship_common_package(spark) -> None:
    root = project_root()
    tmpdir = tempfile.mkdtemp(prefix="common_pkg_")
    archive = shutil.make_archive(os.path.join(tmpdir, "common"), "zip", root, "common")
    spark.sparkContext.addPyFile(archive)


def data_dir() -> str:
    """Thư mục data/: /opt/app/data trong container (CONTRACT mục 2.4)."""
    return os.environ.get("FLOOD_DATA_DIR", os.path.join(project_root(), "data"))


# ---------------------------------------------------------------------------
# Đọc dữ liệu nhiễu của TV1 (common/noise.py → data/noisy/<version>/, CONTRACT mục 5, 5.1)
# ---------------------------------------------------------------------------
NOISE_VERSION = os.environ.get("NOISE_VERSION", "v1")


def noisy_path(which: str, version: str = NOISE_VERSION) -> str:
    """which = "readings" | "ground_truth"."""
    return os.path.join(data_dir(), "noisy", version, f"{which}.parquet")


def read_noisy(spark, which: str, version: str = NOISE_VERSION):
    """Đọc readings.parquet / ground_truth.parquet bằng Spark.

    File do pandas ghi nên event_time có độ chính xác nano giây (TIMESTAMP(NANOS)),
    kiểu Spark 3.5 không đọc được ("Illegal Parquet type"). Bật
    spark.sql.legacy.parquet.nanosAsLong để đọc thành số nguyên rồi đổi lại timestamp.
    Nếu sau này file được ghi ở micro giây, hàm vẫn đọc bình thường.
    """
    from pyspark.sql import functions as F
    spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")
    df = spark.read.parquet(noisy_path(which, version))
    if dict(df.dtypes).get("event_time") == "bigint":
        df = df.withColumn("event_time", F.expr("timestamp_micros(event_time div 1000)"))
    if "monsoon_season" in df.columns:
        df = df.withColumn("monsoon_season", F.col("monsoon_season").cast("int"))
    return df


def read_station_basins(spark):
    """station_id -> basin, từ data/raw/stations_clean.csv (tv2_clean_dataset.py sinh ra)."""
    return (spark.read.option("header", True)
            .csv(os.path.join(data_dir(), "raw", "stations_clean.csv"))
            .select("station_id", "basin"))
