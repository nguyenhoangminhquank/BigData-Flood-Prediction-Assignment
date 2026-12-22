import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import pandas as pd
import torch
from numpy.lib.stride_tricks import sliding_window_view
from torch.utils.data import Dataset

from ml_dl.config import (
    CONTEXT_FEATURES_A,
    CONTEXT_FEATURES_B,
    DATA_NOISY_FILE,
    DATA_RAW_CSV,
    DATA_SILVER_DIR,
    DATA_SILVER_LOCAL_FILE,
    LEAKAGE_COLS,
    PAST_SEQ_FEATURES,
    SEED,
    SEQ_LEN,
    TABULAR_FEATURES_A,
    TABULAR_FEATURES_B,
    TEST_START_YEAR,
    TRAIN_END_YEAR,
    VAL_END_YEAR,
    VAL_START_YEAR,
)


def detect_csv_sep(csv_path: Path) -> str:
    with open(csv_path, "r", encoding="utf-8") as f:
        header = f.readline()
    return ";" if header.count(";") > header.count(",") else ","


def load_base_dataframe(
    source: str = "silver",
    silver_path: Path = None,
    forecast_noise_pct: float = 0.0,
) -> pd.DataFrame:
    """
    Đọc ground truth từ CSV gốc (river_level_m, flood_event_occurred) và ghép cột mực nước
    đầu vào theo nguồn: 'raw' | 'noisy' | 'silver'.
    """
    if not DATA_RAW_CSV.exists():
        raise FileNotFoundError(f"Không thấy file gốc: {DATA_RAW_CSV}")

    sep = detect_csv_sep(DATA_RAW_CSV)
    raw = pd.read_csv(DATA_RAW_CSV, sep=sep, low_memory=False)
    raw = raw.drop(columns=[c for c in LEAKAGE_COLS if c in raw.columns])

    # Hỗ trợ cả yyyy-MM-dd và M/d/yyyy
    dt = pd.to_datetime(raw["date"], format="%Y-%m-%d", errors="coerce", utc=True)
    if dt.isna().any():
        dt_alt = pd.to_datetime(raw["date"], format="%m/%d/%Y", errors="coerce", utc=True)
        dt = dt.fillna(dt_alt)
    raw["event_time"] = dt

    keep_cols = [
        "station_id", "basin", "event_time",
        "rainfall_mm", "river_level_m", "soil_moisture_percent",
        "monsoon_season", "flood_event_occurred",
    ]
    df = raw[keep_cols].copy()

    if source == "raw":
        df["level_input"] = df["river_level_m"].astype(np.float64)
    elif source == "noisy":
        noisy = pd.read_parquet(DATA_NOISY_FILE)
        noisy["event_time"] = pd.to_datetime(noisy["event_time"], utc=True)
        col = "water_level_m" if "water_level_m" in noisy.columns else "level_noisy"
        df = df.merge(
            noisy[["station_id", "event_time", col]].rename(columns={col: "level_input"}),
            on=["station_id", "event_time"],
            how="inner",
        )
    elif source == "silver":
        sp = silver_path
        if sp is None:
            if DATA_SILVER_LOCAL_FILE.exists():
                sp = DATA_SILVER_LOCAL_FILE
            elif DATA_SILVER_DIR.exists() and any(DATA_SILVER_DIR.rglob("*.parquet")):
                sp = DATA_SILVER_DIR
            else:
                raise FileNotFoundError(
                    f"Chưa có dữ liệu Silver tại {DATA_SILVER_LOCAL_FILE} hoặc {DATA_SILVER_DIR}. "
                    "Hãy copy từ laptop hoặc chạy script tái tạo Silver trước."
                )
        silver = pd.read_parquet(sp)
        silver["event_time"] = pd.to_datetime(silver["event_time"], utc=True)
        silver = silver.drop_duplicates(subset=["station_id", "event_time"])
        df = df.merge(
            silver[["station_id", "event_time", "level_filtered"]].rename(columns={"level_filtered": "level_input"}),
            on=["station_id", "event_time"],
            how="inner",
        )
    else:
        raise ValueError(f"source không hợp lệ: {source}")

    df = df.sort_values(["station_id", "event_time"]).reset_index(drop=True)

    # Tạo đặc trưng lịch chu kỳ và lượng mưa dự báo ngày t+1
    month = df["event_time"].dt.month.astype(np.float64)
    df["month"] = month
    df["sin_month"] = np.sin(2.0 * np.pi * month / 12.0)
    df["cos_month"] = np.cos(2.0 * np.pi * month / 12.0)
    df["monsoon_season"] = df["monsoon_season"].astype(np.float64)

    # Tạo rainfall_forecast_next theo từng trạm (có tùy chọn cộng nhiễu ±p%)
    next_rain = df.groupby("station_id")["rainfall_mm"].shift(-1)
    if forecast_noise_pct > 0.0:
        rng = np.random.default_rng(SEED)
        noise = 1.0 + rng.uniform(-forecast_noise_pct, forecast_noise_pct, size=len(df))
        df["rainfall_forecast_next"] = np.maximum(0.0, next_rain * noise)
    else:
        df["rainfall_forecast_next"] = next_rain

    return df


@dataclass
class SplitArrays:
    x_tab: np.ndarray        # (N, F_tab)
    x_seq: np.ndarray        # (N, 7, 5)
    x_ctx: np.ndarray        # (N, F_ctx)
    station_idx: np.ndarray  # (N,) int64
    basin_idx: np.ndarray    # (N,) int64
    y_reg: np.ndarray        # (N,) float32 — river_level_m ngày t+1
    y_clf: np.ndarray        # (N,) float32 — flood_event_occurred ngày t+1
    station_ids: np.ndarray  # (N,) str
    target_dates: np.ndarray # (N,) datetime64[ns]


class FloodTorchDataset(Dataset):
    def __init__(self, split: SplitArrays):
        self.x_tab = torch.from_numpy(split.x_tab)
        self.x_seq = torch.from_numpy(split.x_seq)
        self.x_ctx = torch.from_numpy(split.x_ctx)
        self.station_idx = torch.from_numpy(split.station_idx)
        self.basin_idx = torch.from_numpy(split.basin_idx)
        self.y_reg = torch.from_numpy(split.y_reg)
        self.y_clf = torch.from_numpy(split.y_clf)

    def __len__(self) -> int:
        return self.y_reg.shape[0]

    def __getitem__(self, idx: int):
        return (
            self.x_tab[idx],
            self.x_seq[idx],
            self.x_ctx[idx],
            self.station_idx[idx],
            self.basin_idx[idx],
            self.y_reg[idx],
            self.y_clf[idx],
        )


def _fit_transform_standard(
    train_arr: np.ndarray,
    val_arr: np.ndarray,
    test_arr: np.ndarray,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, Dict[str, list]]:
    """Điền median + chuẩn hóa Z-score CHỈ fit trên tập Train (tránh rò rỉ dữ liệu)."""
    orig_shape_tr = train_arr.shape
    orig_shape_va = val_arr.shape
    orig_shape_te = test_arr.shape
    feat_dim = train_arr.shape[-1]

    tr2 = train_arr.reshape(-1, feat_dim).astype(np.float64)
    va2 = val_arr.reshape(-1, feat_dim).astype(np.float64)
    te2 = test_arr.reshape(-1, feat_dim).astype(np.float64)

    medians = np.nanmedian(tr2, axis=0)
    medians = np.where(np.isnan(medians), 0.0, medians)

    for arr in (tr2, va2, te2):
        nan_mask = np.isnan(arr)
        if nan_mask.any():
            arr[nan_mask] = np.take(medians, np.where(nan_mask)[1])

    mean = tr2.mean(axis=0)
    std = tr2.std(axis=0)
    std = np.where(std < 1e-8, 1.0, std)

    tr_s = ((tr2 - mean) / std).reshape(orig_shape_tr).astype(np.float32)
    va_s = ((va2 - mean) / std).reshape(orig_shape_va).astype(np.float32)
    te_s = ((te2 - mean) / std).reshape(orig_shape_te).astype(np.float32)

    stats = {
        "median": medians.tolist(),
        "mean": mean.tolist(),
        "std": std.tolist(),
    }
    return tr_s, va_s, te_s, stats


def build_dl_splits(
    source: str = "silver",
    scenario: str = "B",
    silver_path: Path = None,
    forecast_noise_pct: float = 0.0,
) -> Tuple[SplitArrays, SplitArrays, SplitArrays, dict]:
    """
    Xây dựng bộ Train / Val / Test khớp tuyệt đối mốc chia thời gian của Spark MLlib.
    Trả về (train_split, val_split, test_split, preprocess_meta).
    """
    df = load_base_dataframe(source=source, silver_path=silver_path, forecast_noise_pct=forecast_noise_pct)

    # Từ điển ánh xạ cố định (alphabetical) cho Embedding
    stations = sorted(df["station_id"].unique().tolist())
    basins = sorted(df["basin"].unique().tolist())
    station_to_idx = {s: i for i, s in enumerate(stations)}
    basin_to_idx = {b: i for i, b in enumerate(basins)}

    tab_cols = TABULAR_FEATURES_B if scenario == "B" else TABULAR_FEATURES_A
    ctx_cols = CONTEXT_FEATURES_B if scenario == "B" else CONTEXT_FEATURES_A

    # Tính các đặc trưng lag/rolling dạng bảng (cho Residual MLP) theo từng trạm
    g = df.groupby("station_id", sort=False)
    df["level_t"] = df["level_input"]
    df["level_lag_1"] = g["level_input"].shift(1)
    df["rain_lag_1"] = g["rainfall_mm"].shift(1)
    df["rain_lag_2"] = g["rainfall_mm"].shift(2)
    df["rain_sum_3d"] = g["rainfall_mm"].transform(lambda s: s.rolling(3, min_periods=3).sum())
    df["rain_sum_7d"] = g["rainfall_mm"].transform(lambda s: s.rolling(7, min_periods=7).sum())

    # Đặc trưng lịch đã biết của ngày t+1
    next_time = g["event_time"].shift(-1)
    next_month = next_time.dt.month.astype(np.float64)
    df["sin_month_next"] = np.sin(2.0 * np.pi * next_month / 12.0)
    df["cos_month_next"] = np.cos(2.0 * np.pi * next_month / 12.0)
    df["monsoon_next"] = ((next_month >= 6) & (next_month <= 10)).astype(np.float64)

    # Nhãn mục tiêu ngày t+1 (luôn là giá trị THẬT từ CSV)
    df["target_event_time"] = next_time
    df["target_level_next"] = g["river_level_m"].shift(-1)
    df["target_flood_next"] = g["flood_event_occurred"].shift(-1)

    # Gom cửa sổ 7 ngày theo từng trạm bằng sliding_window_view (vectorized)
    tab_list, seq_list, ctx_list = [], [], []
    st_idx_list, bs_idx_list = [], []
    y_reg_list, y_clf_list = [], []
    st_id_list, tdate_list, tyear_list = [], [], []

    for st_id, grp in df.groupby("station_id", sort=True):
        n_rows = len(grp)
        if n_rows < SEQ_LEN + 1:
            continue

        # Ma trận chuỗi quá khứ (T, 5) -> sliding window (T-6, 7, 5) -> bỏ ngày cuối cùng (không có t+1)
        past_mat = grp[PAST_SEQ_FEATURES].to_numpy(dtype=np.float64)
        wins = sliding_window_view(past_mat, window_shape=SEQ_LEN, axis=0)[:-1]
        wins = np.transpose(wins, (0, 2, 1))  # (T - 7, 7, 5)

        # Các chỉ số ngày t tương ứng với cửa sổ wins: từ vị trí SEQ_LEN-1 đến T-2
        sub = grp.iloc[SEQ_LEN - 1 : n_rows - 1]
        times_ns = grp["event_time"].to_numpy(dtype="datetime64[D]")
        # Kiểm tra cửa sổ 7 ngày liên tiếp đúng 6 ngày chênh lệch & t+1 cách t đúng 1 ngày
        span_ok = (times_ns[SEQ_LEN - 1 : n_rows - 1] - times_ns[0 : n_rows - SEQ_LEN]) == np.timedelta64(SEQ_LEN - 1, "D")
        next_ok = (times_ns[SEQ_LEN : n_rows] - times_ns[SEQ_LEN - 1 : n_rows - 1]) == np.timedelta64(1, "D")
        valid_mask = span_ok & next_ok & sub["target_level_next"].notna().to_numpy() & sub["target_flood_next"].notna().to_numpy()
        if scenario == "B":
            valid_mask &= sub["rainfall_forecast_next"].notna().to_numpy()

        sub = sub.loc[valid_mask]
        wins = wins[valid_mask]
        if len(sub) == 0:
            continue

        tab_list.append(sub[tab_cols].to_numpy(dtype=np.float64))
        seq_list.append(wins)
        ctx_list.append(sub[ctx_cols].to_numpy(dtype=np.float64))
        st_idx_list.append(np.full(len(sub), station_to_idx[st_id], dtype=np.int64))
        bs_idx_list.append(sub["basin"].map(basin_to_idx).to_numpy(dtype=np.int64))
        y_reg_list.append(sub["target_level_next"].to_numpy(dtype=np.float32))
        y_clf_list.append(sub["target_flood_next"].to_numpy(dtype=np.float32))
        st_id_list.append(sub["station_id"].to_numpy(dtype=str))
        tdate_list.append(sub["target_event_time"].dt.tz_localize(None).to_numpy())
        tyear_list.append(sub["target_event_time"].dt.year.to_numpy(dtype=np.int32))

    x_tab_all = np.concatenate(tab_list, axis=0)
    x_seq_all = np.concatenate(seq_list, axis=0)
    x_ctx_all = np.concatenate(ctx_list, axis=0)
    st_idx_all = np.concatenate(st_idx_list, axis=0)
    bs_idx_all = np.concatenate(bs_idx_list, axis=0)
    y_reg_all = np.concatenate(y_reg_list, axis=0)
    y_clf_all = np.concatenate(y_clf_list, axis=0)
    st_id_all = np.concatenate(st_id_list, axis=0)
    tdate_all = np.concatenate(tdate_list, axis=0)
    tyear_all = np.concatenate(tyear_list, axis=0)

    tr_mask = tyear_all <= TRAIN_END_YEAR
    va_mask = (tyear_all >= VAL_START_YEAR) & (tyear_all <= VAL_END_YEAR)
    te_mask = tyear_all >= TEST_START_YEAR

    tab_tr, tab_va, tab_te, tab_stats = _fit_transform_standard(
        x_tab_all[tr_mask], x_tab_all[va_mask], x_tab_all[te_mask]
    )
    seq_tr, seq_va, seq_te, seq_stats = _fit_transform_standard(
        x_seq_all[tr_mask], x_seq_all[va_mask], x_seq_all[te_mask]
    )
    ctx_tr, ctx_va, ctx_te, ctx_stats = _fit_transform_standard(
        x_ctx_all[tr_mask], x_ctx_all[va_mask], x_ctx_all[te_mask]
    )

    def _pack(mask, xt, xs, xc) -> SplitArrays:
        return SplitArrays(
            x_tab=xt,
            x_seq=xs,
            x_ctx=xc,
            station_idx=st_idx_all[mask],
            basin_idx=bs_idx_all[mask],
            y_reg=y_reg_all[mask],
            y_clf=y_clf_all[mask],
            station_ids=st_id_all[mask],
            target_dates=tdate_all[mask],
        )

    preprocess_meta = {
        "source": source,
        "scenario": scenario,
        "forecast_noise_pct": forecast_noise_pct,
        "seq_len": SEQ_LEN,
        "station_to_idx": station_to_idx,
        "basin_to_idx": basin_to_idx,
        "tabular_features": tab_cols,
        "past_seq_features": PAST_SEQ_FEATURES,
        "context_features": ctx_cols,
        "scalers": {
            "tabular": tab_stats,
            "past_seq": seq_stats,
            "context": ctx_stats,
        },
    }

    return (
        _pack(tr_mask, tab_tr, seq_tr, ctx_tr),
        _pack(va_mask, tab_va, seq_va, ctx_va),
        _pack(te_mask, tab_te, seq_te, ctx_te),
        preprocess_meta,
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["raw", "noisy", "silver"], default="raw")
    ap.add_argument("--scenario", choices=["A", "B"], default="B")
    args = ap.parse_args()

    tr, va, te, meta = build_dl_splits(source=args.source, scenario=args.scenario)
    for name, sp in [("Train", tr), ("Val  ", va), ("Test ", te)]:
        n_pos = int(sp.y_clf.sum())
        print(
            f"{name}: n={len(sp.y_reg):>6} | flood={n_pos:>4} ({n_pos/len(sp.y_reg)*100:.3f}%) | "
            f"tab={sp.x_tab.shape} | seq={sp.x_seq.shape} | ctx={sp.x_ctx.shape}"
        )