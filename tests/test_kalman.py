"""Kiểm thử nhanh module Kalman (không cần Spark).

    pip install pytest pandas numpy pyyaml
    python -m pytest tests -q
"""
import math
import os
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.kalman import (OUTPUT_COLUMNS, DetectorParams, KalmanConfig, StationParams,  # noqa: E402
                           filter_station, make_stateful_fn)

P = StationParams(a=0.0, b_rain=0.13, b_log=0.13, c_month=[2.5] * 12, s_month=[0.3] * 12,
                  q_rain=0.03, q_log=0.0, r=0.09, x0=3.0, p0=4.0)
CFG = KalmanConfig(stations={"S1": P}, default=P, detector=DetectorParams())


def make_series(n=200, seed=0):
    rng = np.random.default_rng(seed)
    rain = rng.gamma(1.5, 8.0, n)
    truth = 0.13 * rain + 0.13 * np.log1p(rain) + 2.5 + rng.normal(0, 0.3 + 0.03 * rain)
    z = np.round(truth + rng.normal(0, 0.3, n), 2)
    return pd.DataFrame({
        "message_id": [f"S1_{i}" for i in range(n)],
        "station_id": "S1",
        "event_time": pd.date_range("2022-01-01", periods=n, freq="D"),
        "rainfall_mm": rain, "water_level_m": z, "truth": truth,
    })


class FakeState:
    """Giả lập GroupState của Spark cho applyInPandasWithState."""
    def __init__(self):
        self._v = None

    @property
    def exists(self):
        return self._v is not None

    @property
    def get(self):
        return self._v

    def update(self, v):
        self._v = tuple(v)


def test_output_columns_and_fill():
    df = make_series()
    df.loc[[10, 50, 51, 52], "water_level_m"] = np.nan
    out, _ = filter_station(df, CFG)
    for c in OUTPUT_COLUMNS:
        assert c in out.columns
    assert out["level_filtered"].notna().all()            # có giá trị cả khi đầu vào null
    assert out.loc[10, "fault_flag"] == 0                  # mất gói lẻ: không gắn cờ
    assert out.loc[[51, 52], "fault_flag"].eq(1).all()     # dropout từ ngày thứ 2
    assert math.isnan(out.loc[10, "innovation"])


def test_filter_improves_on_noise():
    df = make_series(2000)
    out, _ = filter_station(df, CFG)
    raw = np.sqrt(np.mean((df.water_level_m - df.truth) ** 2))
    filt = np.sqrt(np.mean((out.level_filtered - df.truth) ** 2))
    assert filt < raw


def test_spike_and_stuck_detected():
    df = make_series()
    df.loc[30, "water_level_m"] += 8.0
    df.loc[100:110, "water_level_m"] = df.loc[99, "water_level_m"]
    out, _ = filter_station(df, CFG)
    assert out.loc[30, "fault_flag"] == 1 and "spike" in out.loc[30, "fault_reason"]
    assert out.loc[100:110, "fault_flag"].eq(1).all()
    assert abs(out.loc[30, "level_filtered"] - df.loc[30, "truth"]) < 3.0   # không bị gai kéo theo


def test_streaming_equals_batch_and_ignores_replay():
    df = make_series(300)
    batch, _ = filter_station(df, CFG)
    fn = make_stateful_fn(CFG)
    state = FakeState()
    outs = []
    chunks = [df.iloc[i:i + 37] for i in range(0, len(df), 37)]
    chunks.insert(3, df.iloc[50:60])                       # Kafka phát lại bản tin cũ
    for ch in chunks:
        shuffled = ch.sample(frac=1.0, random_state=1)     # thứ tự trong lô bị xáo trộn
        outs.extend(fn(("S1",), iter([shuffled]), state))
    stream = pd.concat(outs).sort_values("event_time").reset_index(drop=True)
    assert len(stream) == len(batch)
    np.testing.assert_allclose(stream.level_filtered, batch.level_filtered, atol=1e-12)
    assert (stream.fault_flag.values == batch.fault_flag.values).all()


def test_json_roundtrip(tmp_path):
    p = tmp_path / "params.json"
    CFG.to_json(str(p))
    cfg2 = KalmanConfig.from_json(str(p))
    df = make_series()
    a, _ = filter_station(df, CFG)
    b, _ = filter_station(df, cfg2)
    pd.testing.assert_frame_equal(a, b)


@pytest.mark.skipif(not os.path.exists(os.path.join(os.path.dirname(__file__), "..", "common", "kalman_params.json")),
                    reason="chưa chạy tv2_kalman_fit.py")
def test_params_file_valid():
    cfg = KalmanConfig.from_json()
    assert len(cfg.stations) == 50
    for p in cfg.stations.values():
        assert len(p.c_month) == 12 and len(p.s_month) == 12 and p.r > 0
