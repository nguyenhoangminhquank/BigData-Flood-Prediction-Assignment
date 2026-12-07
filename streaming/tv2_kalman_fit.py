"""Ước lượng tham số Kalman theo trạm + chọn ngưỡng bộ phát hiện (chỉ dùng train 2000–2018).

    docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_fit.py

Đầu vào : data/noisy/v1/readings.parquet, data/noisy/v1/ground_truth.parquet
          (module nhiễu của TV1: docker exec spark-master python3 /opt/app/common/noise.py)
Đầu ra  : common/kalman_params.json          tham số theo trạm + ngưỡng bộ phát hiện (TV1 nạp file này)
          data/reports/kalman/fit_params.csv  bảng tham số (đưa vào báo cáo)
          data/reports/kalman/detector_grid.csv  kết quả dò lưới ngưỡng trên train

Hai bước đều chạy phân tán theo trạm bằng groupBy("station_id").applyInPandas:
1. mỗi trạm tự ước lượng (a, b, c_tháng, s_tháng, q, R) trên dữ liệu của mình;
2. mỗi trạm chạy bộ lọc với từng tổ hợp ngưỡng trong lưới và trả về số TP/FP/FN/TN;
   driver cộng dồn và chọn tổ hợp có F1 cao nhất.
"""
from __future__ import annotations

import itertools
import json
import os
import sys
from dataclasses import asdict, replace
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402

from common.kalman import DEFAULT_PARAMS_PATH, DetectorParams  # noqa: E402
from common.spark_utils import data_dir, read_noisy, ship_common_package  # noqa: E402

TRAIN_END_YEAR = 2018

GRID = dict(
    spike_z=[3.0, 3.5, 4.0, 4.5, 5.0],
    ewma_lambda=[0.03, 0.05, 0.08, 0.12, 0.16, 0.20],
    ewma_k=[2.5, 3.0, 3.5, 4.0, 5.0],
    flat_min_repeats=[1, 2],
)

FIT_SCHEMA = ("station_id string, a double, b_rain double, b_log double, c_month array<double>, "
              "s_month array<double>, q_rain double, q_log double, r double, x0 double, p0 double, "
              "q_const double, q_randomwalk double, resid_z_std double, resid_z_gt4 double, n_train long")
GRID_SCHEMA = "station_id string, cfg_id int, tp long, fp long, fn long, tn long"


def load_joined(spark):
    readings = read_noisy(spark, "readings")
    gt = read_noisy(spark, "ground_truth").select("message_id", "level_true", "fault_type", "fault_id")
    return readings.join(gt, "message_id")


def main() -> None:
    spark = (SparkSession.builder.appName("tv2-kalman-fit")
             .config("spark.sql.session.timeZone", "UTC")  # CONTRACT mục 1: thời gian theo UTC
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ship_common_package(spark)
    base = data_dir()
    out_dir = os.path.join(base, "reports", "kalman")
    os.makedirs(out_dir, exist_ok=True)

    train = (load_joined(spark)
             .filter(F.year("event_time") <= TRAIN_END_YEAR)
             .select("station_id", "event_time", "rainfall_mm", "water_level_m", "level_true", "fault_type")
             .repartition("station_id").cache())
    print(f"[fit] Số dòng train: {train.count():,}")

    # ---------- 1. ước lượng tham số theo trạm ----------
    def fit_fn(pdf):
        from common.kalman_fit import fit_station
        return pd.DataFrame([fit_station(pdf)])

    rows = [r.asDict() for r in train.groupBy("station_id").applyInPandas(fit_fn, schema=FIT_SCHEMA).collect()]
    rows.sort(key=lambda r: r["station_id"])
    fit_df = pd.DataFrame(rows)
    fit_df.to_csv(os.path.join(out_dir, "fit_params.csv"), index=False)
    print(fit_df[["station_id", "a", "b_rain", "b_log", "q_rain", "r", "resid_z_std"]].describe().round(3))

    from common.kalman_fit import config_from_rows
    base_cfg = config_from_rows(rows)

    # ---------- 2. dò lưới ngưỡng bộ phát hiện ----------
    combos = [dict(zip(GRID, v)) for v in itertools.product(*GRID.values())]
    print(f"[fit] Dò {len(combos)} tổ hợp ngưỡng trên {len(rows)} trạm")

    def grid_fn(pdf):
        from common.kalman import filter_station
        from common.kalman_fit import detection_counts
        out = []
        sid = pdf["station_id"].iloc[0]
        for i, c in enumerate(combos):
            cfg = replace(base_cfg, detector=replace(base_cfg.detector, **c))
            res, _ = filter_station(pdf, cfg)
            cnt = detection_counts(res["fault_type"], res["fault_flag"])
            out.append(dict(station_id=sid, cfg_id=i, **cnt))
        return pd.DataFrame(out)

    grid = (train.groupBy("station_id").applyInPandas(grid_fn, schema=GRID_SCHEMA)
            .groupBy("cfg_id").agg(*[F.sum(c).alias(c) for c in ("tp", "fp", "fn", "tn")])
            .toPandas().sort_values("cfg_id"))
    grid = pd.concat([pd.DataFrame(combos), grid.reset_index(drop=True).drop(columns="cfg_id")], axis=1)
    grid["precision"] = grid.tp / (grid.tp + grid.fp)
    grid["recall"] = grid.tp / (grid.tp + grid.fn)
    grid["f1"] = 2 * grid.precision * grid.recall / (grid.precision + grid.recall)
    grid["false_alarm_rate"] = grid.fp / (grid.fp + grid.tn)
    grid = grid.sort_values("f1", ascending=False)
    grid.to_csv(os.path.join(out_dir, "detector_grid.csv"), index=False)
    print(grid.head(10).round(4).to_string(index=False))

    best = grid.iloc[0]
    detector = replace(DetectorParams(), spike_z=float(best.spike_z), ewma_lambda=float(best.ewma_lambda),
                       ewma_k=float(best.ewma_k), flat_min_repeats=int(best.flat_min_repeats))
    cfg = replace(base_cfg, detector=detector, meta=dict(
        created_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        trained_on=f"2000-01-01..{TRAIN_END_YEAR}-12-31",
        selection="F1 phát hiện lỗi (spike, stuck, drift, dropout) trên train",
        train_f1=round(float(best.f1), 4), train_precision=round(float(best.precision), 4),
        train_recall=round(float(best.recall), 4),
        model="x_t = a*x_{t-1} + b_rain*r_t + b_log*ln(1+r_t) + c_month[m]; "
              "sd(w_t) = s_month[m] + q_rain*r_t + q_log*ln(1+r_t); z_t = x_t + v_t, var(v_t) = r",
    ))
    params_path = os.environ.get("KALMAN_PARAMS_PATH", DEFAULT_PARAMS_PATH)
    cfg.to_json(params_path)
    print(f"[fit] Ngưỡng chọn: {asdict(detector)}")
    print(f"[fit] Đã ghi {params_path}")
    spark.stop()


if __name__ == "__main__":
    main()
