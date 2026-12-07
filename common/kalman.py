"""Kalman filter có biến điều khiển lượng mưa + phát hiện cảm biến hỏng (TV2).

Giao diện theo CONTRACT mục 7: hàm nhận và trả về pandas DataFrame của MỘT trạm,
dùng được với `applyInPandas` (batch) và `applyInPandasWithState` (streaming).

Mô hình (một chiều, bước thời gian = 1 ngày)
--------------------------------------------
    trạng thái : x_t = a·x_{t-1} + b_rain·r_t + b_log·ln(1+r_t) + c_m + w_t,   w_t ~ N(0, Q_t)
    đo đạc     : z_t = x_t + v_t,                                          v_t ~ N(0, R)
    với          sqrt(Q_t) = s_m + q_rain·r_t + q_log·ln(1+r_t)
                 m = tháng của ngày t  (c_m: mực nước nền theo mùa; s_m: độ bất định nền theo mùa)

    r_t = rainfall_mm (không nhiễu, biến điều khiển), z_t = water_level_m (có thể null).

EDA cho thấy mực nước gần như là hàm của mưa cùng ngày (r ≈ 0,96) và chỉ phụ thuộc
yếu vào hôm trước (r ≈ 0,22): mô hình random walk x_t = x_{t-1} + w_t sẽ làm mượt
mất tín hiệu thật, nên lượng mưa được đưa vào làm đầu vào điều khiển. Thành phần
ln(1+r) bắt độ cong của quan hệ mưa – mực nước; c_m bắt phần mực nước tăng theo mùa
mà mưa không giải thích (tháng 4–5 mực nước lên dù mưa không đổi); Q_t tăng theo mưa
để bộ lọc tin số đo hơn vào ngày lũ (mô hình kém chắc chắn) và tin mô hình hơn vào ngày khô.

Phát hiện cảm biến hỏng (dựa trên innovation ν_t = z_t − x̂_t|t−1)
----------------------------------------------------------------
innovation_z = ν_t / sqrt(P_t|t−1 + R) ~ N(0, 1) khi cảm biến bình thường.

    spike   : |innovation_z| > spike_z                       (một ngày, loại bỏ khỏi bước cập nhật)
    drift   : EWMA của innovation_z vượt ±ewma_k·σ_EWMA      (innovation lệch cùng dấu nhiều ngày liên tiếp)
              -> không bỏ số đo mà trừ đi độ lệch ước lượng (EWMA của innovation, đơn vị m)
    stuck   : giá trị đo lặp lại ≥ flat_min_repeats lần liên tiếp (kiểm tra "flatline")
    dropout : null ≥ dropout_min_nulls ngày liên tiếp         (một ngày null lẻ = mất gói, không gắn cờ)

Khi có spike / stuck, số đo bị bỏ qua (không cập nhật) và level_filtered lấy giá trị dự
đoán của mô hình; khi có drift, số đo được hiệu chỉnh độ lệch rồi mới cập nhật → bộ lọc
không bị kéo theo cảm biến hỏng.

Trạng thái giữ giữa các lô (streaming): x, P, anomaly_run (số ngày bất thường liên tiếp),
last_event_ms (event_time cuối đã xử lý, epoch ms) và các biến của bộ phát hiện
(last_z, flat_run, null_run, ewma, bias_m).
"""
from __future__ import annotations

import json
import math
import os
from dataclasses import asdict, dataclass, field
from typing import Iterator

import numpy as np
import pandas as pd

DEFAULT_PARAMS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kalman_params.json")

OUTPUT_COLUMNS = ["level_filtered", "innovation", "innovation_z", "fault_flag", "fault_reason"]
OUTPUT_DDL = "level_filtered double, innovation double, innovation_z double, fault_flag int, fault_reason string"
STATE_DDL = ("x double, P double, anomaly_run int, last_event_ms long, "
             "last_z double, flat_run int, null_run int, ewma double, bias_m double")


# ---------------------------------------------------------------------------
# Tham số
# ---------------------------------------------------------------------------
@dataclass
class StationParams:
    a: float
    b_rain: float
    b_log: float
    c_month: list            # 12 hệ số chặn theo tháng (dòng chảy nền theo mùa, ví dụ tuyết tan tháng 4–5)
    s_month: list            # 12 độ lệch chuẩn nền của sai số quá trình theo tháng
    q_rain: float
    q_log: float
    r: float
    x0: float = 5.0
    p0: float = 4.0

    def process_sd(self, rain: float, month: int) -> float:
        return max(self.s_month[month - 1] + self.q_rain * rain + self.q_log * math.log1p(rain), 0.05)

    def predict(self, x: float, P: float, rain: float, month: int) -> tuple[float, float]:
        x_pred = (self.a * x + self.b_rain * rain + self.b_log * math.log1p(rain)
                  + self.c_month[month - 1])
        q_sd = self.process_sd(rain, month)
        return x_pred, self.a * self.a * P + q_sd * q_sd


@dataclass
class DetectorParams:
    spike_z: float = 4.0
    ewma_lambda: float = 0.05
    ewma_k: float = 3.0
    correct_drift: bool = True       # trừ độ lệch ước lượng khi đang drift
    flat_eps: float = 0.005          # nửa độ phân giải cảm biến (1 cm)
    flat_min_repeats: int = 2        # z_t = z_{t-1} = z_{t-2}  -> stuck
    dropout_min_nulls: int = 2
    reject_on_fault: bool = True     # bỏ qua số đo khi có spike / stuck

    @property
    def ewma_threshold(self) -> float:
        lam = self.ewma_lambda
        return self.ewma_k * math.sqrt(lam / (2.0 - lam))


@dataclass
class KalmanConfig:
    stations: dict[str, StationParams]
    default: StationParams
    detector: DetectorParams = field(default_factory=DetectorParams)
    meta: dict = field(default_factory=dict)

    def for_station(self, station_id: str) -> StationParams:
        return self.stations.get(station_id, self.default)

    # ---- đọc / ghi file cấu hình ----
    def to_json(self, path: str = DEFAULT_PARAMS_PATH) -> None:
        obj = {
            "meta": self.meta,
            "detector": asdict(self.detector),
            "default": asdict(self.default),
            "stations": {k: asdict(v) for k, v in sorted(self.stations.items())},
        }
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, indent=2, ensure_ascii=False)

    @classmethod
    def from_json(cls, path: str = DEFAULT_PARAMS_PATH) -> "KalmanConfig":
        with open(path, "r", encoding="utf-8") as fh:
            obj = json.load(fh)
        return cls(
            stations={k: StationParams(**v) for k, v in obj["stations"].items()},
            default=StationParams(**obj["default"]),
            detector=DetectorParams(**obj.get("detector", {})),
            meta=obj.get("meta", {}),
        )


# ---------------------------------------------------------------------------
# Lõi bộ lọc: một bước và cả chuỗi
# ---------------------------------------------------------------------------
def initial_state(p: StationParams) -> dict:
    return dict(x=p.x0, P=p.p0, anomaly_run=0, last_event_ms=None,
                last_z=None, flat_run=0, null_run=0, ewma=0.0, bias_m=0.0)


def _is_missing(v) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def step(state: dict, rain: float, z, month: int, p: StationParams, d: DetectorParams):
    """Một bước dự đoán + cập nhật. Trả về (level_filtered, innovation, innovation_z,
    fault_flag, fault_reason) và cập nhật `state` tại chỗ."""
    rain = 0.0 if _is_missing(rain) else max(0.0, float(rain))
    x_pred, P_pred = p.predict(state["x"], state["P"], rain, month)
    reasons = []

    if _is_missing(z):
        state["null_run"] += 1
        state["flat_run"] = 0
        if state["null_run"] >= d.dropout_min_nulls:
            reasons.append("dropout")
        state["x"], state["P"] = x_pred, P_pred
        innov = innov_z = None
    else:
        z = float(z)
        S = P_pred + p.r
        sqrt_s = math.sqrt(S)
        innov = z - x_pred
        innov_z = innov / sqrt_s
        state["null_run"] = 0

        last_z = state["last_z"]
        state["flat_run"] = state["flat_run"] + 1 if (last_z is not None and abs(z - last_z) <= d.flat_eps) else 0
        state["last_z"] = z

        drifting = abs(state["ewma"]) > d.ewma_threshold
        bias = state["bias_m"] if (drifting and d.correct_drift) else 0.0
        resid_z = (innov - bias) / sqrt_s          # innovation sau khi trừ độ lệch (nếu đang drift)

        if abs(resid_z) > d.spike_z:
            reasons.append("spike")
        if state["flat_run"] >= d.flat_min_repeats:
            reasons.append("stuck")
        # EWMA chỉ học từ số đo không phải gai và không lặp giá trị
        if not reasons and state["flat_run"] == 0:
            lam = d.ewma_lambda
            state["ewma"] = (1.0 - lam) * state["ewma"] + lam * innov_z
            state["bias_m"] = (1.0 - lam) * state["bias_m"] + lam * innov
            drifting = abs(state["ewma"]) > d.ewma_threshold
            bias = state["bias_m"] if (drifting and d.correct_drift) else 0.0
        if drifting:
            reasons.append("drift")

        if d.reject_on_fault and ("spike" in reasons or "stuck" in reasons):
            state["x"], state["P"] = x_pred, P_pred
        else:
            K = P_pred / S
            state["x"] = x_pred + K * (innov - bias)
            state["P"] = (1.0 - K) * P_pred

    flag = 1 if reasons else 0
    state["anomaly_run"] = state["anomaly_run"] + 1 if flag else 0
    return state["x"], innov, innov_z, flag, ",".join(reasons)


def filter_station(pdf: pd.DataFrame, cfg: KalmanConfig, state: dict | None = None
                   ) -> tuple[pd.DataFrame, dict]:
    """Lọc chuỗi của MỘT trạm. Giữ nguyên các cột đầu vào, thêm OUTPUT_COLUMNS.

    `state` = trạng thái cuối của lô trước (streaming); None = bắt đầu từ đầu.
    Các dòng có event_time <= last_event_ms (đã xử lý ở lô trước, ví dụ khi Kafka
    phát lại) bị bỏ qua để kết quả không phụ thuộc việc xử lý lại.
    """
    if pdf.empty:
        empty = {"level_filtered": "float64", "innovation": "float64", "innovation_z": "float64",
                 "fault_flag": "int32", "fault_reason": "object"}
        return pdf.assign(**{c: pd.Series(dtype=t) for c, t in empty.items()}), state
    pdf = pdf.sort_values("event_time", kind="mergesort").reset_index(drop=True)
    sid = str(pdf["station_id"].iloc[0])
    p = cfg.for_station(sid)
    d = cfg.detector
    if state is None:
        state = initial_state(p)

    ems = pd.to_datetime(pdf["event_time"], utc=True).astype("int64") // 1_000_000
    if state["last_event_ms"] is not None:
        keep = (ems > state["last_event_ms"]).to_numpy()
        pdf, ems = pdf.loc[keep].reset_index(drop=True), ems[keep].reset_index(drop=True)
    # bỏ bản tin trùng event_time trong cùng lô (giữ bản đầu)
    dup = ems.duplicated().to_numpy()
    if dup.any():
        pdf, ems = pdf.loc[~dup].reset_index(drop=True), ems[~dup].reset_index(drop=True)

    n = len(pdf)
    lf = np.empty(n); inv = np.full(n, np.nan); ivz = np.full(n, np.nan)
    flag = np.zeros(n, dtype=np.int32); reason = [""] * n
    rains = pdf["rainfall_mm"].to_numpy(dtype=float)
    zs = pdf["water_level_m"].to_numpy(dtype=float)
    months = pd.to_datetime(pdf["event_time"], utc=True).dt.month.to_numpy()
    for i in range(n):
        lf[i], a, b, flag[i], reason[i] = step(state, rains[i], zs[i], int(months[i]), p, d)
        if a is not None:
            inv[i], ivz[i] = a, b
    if n:
        state["last_event_ms"] = int(ems.iloc[-1])

    out = pdf.copy()
    out["level_filtered"] = lf
    out["innovation"] = inv
    out["innovation_z"] = ivz
    out["fault_flag"] = flag
    out["fault_reason"] = reason
    return out, state


# ---------------------------------------------------------------------------
# Gói cho Spark
# ---------------------------------------------------------------------------
def output_schema(input_schema):
    """Schema đầu ra = schema đầu vào + 5 cột của bộ lọc (dùng cho applyInPandas*)."""
    from pyspark.sql import types as T
    fields = list(input_schema.fields) + [
        T.StructField("level_filtered", T.DoubleType(), True),
        T.StructField("innovation", T.DoubleType(), True),
        T.StructField("innovation_z", T.DoubleType(), True),
        T.StructField("fault_flag", T.IntegerType(), True),
        T.StructField("fault_reason", T.StringType(), True),
    ]
    return T.StructType(fields)


def make_batch_fn(cfg: KalmanConfig):
    """Hàm cho `df.groupBy("station_id").applyInPandas(fn, schema=output_schema(df.schema))`."""
    def fn(pdf: pd.DataFrame) -> pd.DataFrame:
        out, _ = filter_station(pdf, cfg, None)
        return out
    return fn


def _state_to_tuple(s: dict) -> tuple:
    return (float(s["x"]), float(s["P"]), int(s["anomaly_run"]),
            None if s["last_event_ms"] is None else int(s["last_event_ms"]),
            None if s["last_z"] is None else float(s["last_z"]),
            int(s["flat_run"]), int(s["null_run"]), float(s["ewma"]), float(s["bias_m"]))


def _tuple_to_state(t: tuple) -> dict:
    x, P, run, last_ms, last_z, flat, nulls, ewma, bias_m = t
    return dict(x=x, P=P, anomaly_run=run, last_event_ms=last_ms,
                last_z=last_z, flat_run=flat, null_run=nulls, ewma=ewma, bias_m=bias_m)


def make_stateful_fn(cfg: KalmanConfig, output_columns: list[str] | None = None):
    """Hàm cho Structured Streaming:

        fn = make_stateful_fn(cfg, out_schema.fieldNames())
        df.groupBy("station_id").applyInPandasWithState(
            fn, outputStructType=out_schema, stateStructType=STATE_DDL,
            outputMode="append", timeoutConf="NoTimeout")

    Trạng thái bộ lọc của từng trạm được Spark lưu trong state store (nằm trong
    checkpoint), nên dừng/khởi động lại job vẫn lọc tiếp đúng chỗ.
    """
    def fn(key, pdf_iter: Iterator[pd.DataFrame], state) -> Iterator[pd.DataFrame]:
        frames = [p for p in pdf_iter if not p.empty]
        if not frames:
            return
        pdf = pd.concat(frames, ignore_index=True)
        prev = _tuple_to_state(state.get) if state.exists else None
        out, new_state = filter_station(pdf, cfg, prev)
        state.update(_state_to_tuple(new_state))
        if output_columns is not None:
            out = out[output_columns]
        if len(out):
            yield out
    return fn
