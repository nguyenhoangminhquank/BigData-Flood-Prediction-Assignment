"""Ước lượng tham số Kalman theo trạm và chấm điểm bộ lọc / bộ phát hiện (TV2).

Chỉ dùng tập train 2000–2018 để ước lượng (CONTRACT mục 7).

- Mô hình quá trình (a, b_rain, b_log, c, q0, q1): hiệu chuẩn trên chuỗi mực nước
  lịch sử (`river_level_m`, coi như số liệu trạm chuẩn đã kiểm định) bằng bình phương
  tối thiểu có trọng số; độ lệch chuẩn sai số quá trình được mô hình hóa là hàm
  tuyến tính của lượng mưa.
- Nhiễu đo R: "hiệu chuẩn cảm biến" — so số đo cảm biến với số liệu chuẩn trong
  giai đoạn train, dùng ước lượng bền vững (MAD) nên không bị gai / lỗi kéo lệch;
  không dùng nhãn lỗi.
- Ngưỡng bộ phát hiện: chọn trên train theo F1 so với nhãn lỗi giả lập.
"""
from __future__ import annotations

import math
from dataclasses import replace

import numpy as np
import pandas as pd

from common.kalman import DetectorParams, KalmanConfig, StationParams, filter_station

FAULT_POSITIVE = ("spike", "stuck", "drift", "dropout")   # 'missing' (mất gói lẻ) không tính là hỏng


def fit_process_model(level: np.ndarray, rain: np.ndarray, month: np.ndarray, n_iter: int = 5) -> dict:
    """WLS lặp:  x_t ~ a·x_{t-1} + b_rain·r_t + b_log·ln(1+r_t) + c_m
                sd(w_t) = s_m + q_rain·r_t + q_log·ln(1+r_t)
    (m = tháng). sd được ước lượng bằng hồi quy |e|·sqrt(π/2) (E|e| = sd·sqrt(2/π) với
    phân phối chuẩn), rồi dùng 1/sd² làm trọng số cho vòng lặp kế tiếp."""
    y, xp, r, m = level[1:], level[:-1], rain[1:], month[1:].astype(int)
    D = np.eye(12)[m - 1]
    X = np.c_[xp, r, np.log1p(r), D]
    A = np.c_[D, r, np.log1p(r)]
    w = np.ones_like(y)
    for _ in range(n_iter):
        sw = np.sqrt(w)
        beta = np.linalg.lstsq(X * sw[:, None], y * sw, rcond=None)[0]
        res = y - X @ beta
        q = np.linalg.lstsq(A, np.abs(res) * math.sqrt(math.pi / 2), rcond=None)[0]
        sd = np.maximum(A @ q, 0.05)
        w = 1.0 / sd ** 2
    z = res / sd
    return dict(a=float(beta[0]), b_rain=float(beta[1]), b_log=float(beta[2]),
                c_month=[float(v) for v in beta[3:15]],
                s_month=[float(v) for v in q[:12]], q_rain=float(q[12]), q_log=float(q[13]),
                x0=float(np.median(level)), p0=float(np.var(level)),
                q_const=float(np.sqrt(np.mean(sd ** 2))),                 # cho biến thể Q hằng số
                q_randomwalk=float(np.var(np.diff(level))),               # cho Kalman random walk
                resid_z_std=float(np.std(z)), resid_z_gt4=float(np.mean(np.abs(z) > 4)))


def estimate_r(noisy: np.ndarray, truth: np.ndarray) -> float:
    """R = (1.4826·MAD(z − x_chuẩn))², bỏ qua ngày null."""
    d = noisy - truth
    d = d[~np.isnan(d)]
    mad = np.median(np.abs(d - np.median(d)))
    return float(max((1.4826 * mad) ** 2, 1e-4))


def fit_station(pdf: pd.DataFrame) -> dict:
    """pdf: một trạm, tập train, có cột event_time, rainfall_mm, level_true, water_level_m."""
    pdf = pdf.sort_values("event_time")
    month = pd.to_datetime(pdf["event_time"], utc=True).dt.month.to_numpy()
    pm = fit_process_model(pdf["level_true"].to_numpy(float), pdf["rainfall_mm"].to_numpy(float), month)
    pm["r"] = estimate_r(pdf["water_level_m"].to_numpy(float), pdf["level_true"].to_numpy(float))
    pm["station_id"] = str(pdf["station_id"].iloc[0])
    pm["n_train"] = int(len(pdf))
    return pm


def config_from_rows(rows: list[dict], detector: DetectorParams | None = None, meta: dict | None = None
                     ) -> KalmanConfig:
    keys = ["a", "b_rain", "b_log", "c_month", "s_month", "q_rain", "q_log", "r", "x0", "p0"]

    def conv(v):
        return [float(x) for x in v] if isinstance(v, (list, tuple, np.ndarray)) else float(v)
    stations = {r["station_id"]: StationParams(**{k: conv(r[k]) for k in keys}) for r in rows}
    med = {k: conv(np.median(np.array([conv(r[k]) for r in rows]), axis=0)) for k in keys}
    return KalmanConfig(stations=stations, default=StationParams(**med),
                        detector=detector or DetectorParams(), meta=meta or {})


# ---------------------------------------------------------------------------
# Các biến thể để so sánh (ablation)
# ---------------------------------------------------------------------------
def random_walk_filter(z: np.ndarray, q: float, r: float, x0: float, p0: float = 4.0) -> np.ndarray:
    """Kalman cơ bản: x_t = x_{t-1} + w_t (chỉ dùng giá trị trước đó)."""
    x, P = x0, p0
    out = np.empty(len(z))
    for i, zi in enumerate(z):
        P = P + q
        if not math.isnan(zi):
            K = P / (P + r)
            x, P = x + K * (zi - x), (1 - K) * P
        out[i] = x
    return out


def variant_config(cfg: KalmanConfig, variant: str, q_const: dict | None = None) -> KalmanConfig:
    """'const_q' : Q hằng số theo trạm (= trung bình Q_t trên train), không phát hiện lỗi
       'hetero_q': Q theo mưa + tháng, không phát hiện lỗi
       'full'    : Q theo mưa + tháng, phát hiện lỗi, bỏ số đo gai/treo, hiệu chỉnh drift"""
    off = replace(cfg.detector, spike_z=1e9, ewma_k=1e9, flat_min_repeats=10 ** 9,
                  dropout_min_nulls=10 ** 9, reject_on_fault=False, correct_drift=False)
    if variant == "full":
        return cfg
    if variant == "hetero_q":
        return replace(cfg, detector=off)
    if variant == "const_q":
        st = {k: replace(v, s_month=[q_const[k]] * 12, q_rain=0.0, q_log=0.0) for k, v in cfg.stations.items()}
        return replace(cfg, stations=st, detector=off)
    raise ValueError(variant)


# ---------------------------------------------------------------------------
# Chấm điểm
# ---------------------------------------------------------------------------
def rmse(a, b) -> float:
    a, b = np.asarray(a, float), np.asarray(b, float)
    m = ~(np.isnan(a) | np.isnan(b))
    return float(np.sqrt(np.mean((a[m] - b[m]) ** 2))) if m.any() else float("nan")


def detection_counts(fault_type: pd.Series, flag: pd.Series) -> dict:
    y = fault_type.isin(FAULT_POSITIVE).to_numpy()
    f = flag.to_numpy().astype(bool)
    tp, fp = int((y & f).sum()), int((~y & f).sum())
    fn, tn = int((y & ~f).sum()), int((~y & ~f).sum())
    return dict(tp=tp, fp=fp, fn=fn, tn=tn)


def prf(c: dict) -> dict:
    p = c["tp"] / (c["tp"] + c["fp"]) if c["tp"] + c["fp"] else float("nan")
    r = c["tp"] / (c["tp"] + c["fn"]) if c["tp"] + c["fn"] else float("nan")
    f1 = 2 * p * r / (p + r) if p == p and r == r and p + r else float("nan")
    far = c["fp"] / (c["fp"] + c["tn"]) if c["fp"] + c["tn"] else float("nan")
    return dict(precision=p, recall=r, f1=f1, false_alarm_rate=far)


def run_filter(df: pd.DataFrame, cfg: KalmanConfig) -> pd.DataFrame:
    """Chạy bộ lọc cho nhiều trạm bằng pandas (dùng trong notebook / tinh chỉnh)."""
    outs = [filter_station(g, cfg)[0] for _, g in df.groupby("station_id", sort=True)]
    return pd.concat(outs, ignore_index=True)
