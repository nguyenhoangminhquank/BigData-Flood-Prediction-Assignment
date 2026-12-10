"""
Module sinh nhiễu cảm biến mực nước (bước 6, TV1).

Chạy trong container Spark (đã có pandas, numpy, pyarrow, pyyaml):
    docker exec spark-master python3 /opt/app/common/noise.py --station ASIA_0001   # thử 1 trạm, không ghi file
    docker exec spark-master python3 /opt/app/common/noise.py                       # sinh toàn bộ, ghi Parquet

Đầu ra (CONTRACT mục 3, 5, 9):
    <output_dir>/readings.parquet      dữ liệu cảm biến gửi lên (Producer đọc file này)
    <output_dir>/ground_truth.parquet  đáp án lỗi, chỉ dùng để đánh giá
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

DEFAULT_CONFIG = "/opt/app/common/noise_config.yaml"
TEST_START_YEAR = 2022

RAW_COLS = [
    "station_id", "date", "rainfall_mm", "river_level_m", "soil_moisture_percent",
    "monsoon_season", "data_quality_score", "flood_event_occurred",
]

def load_config(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_raw(csv_path):
    df = pd.read_csv(csv_path, sep=";", usecols=RAW_COLS, low_memory=False)
    df["event_time"] = pd.to_datetime(df["date"], format="%m/%d/%Y", utc=True)
    df = df.drop(columns="date")
    return df.sort_values(["station_id", "event_time"]).reset_index(drop=True)


# Đặt vị trí các đợt lỗi (quyết định NGÀY NÀO lỗi gì)
def place_episodes(fault, per_year, length_range, years, occupied, labels, rng, gap, max_tries):
    """Mỗi năm đặt `per_year` đợt lỗi dài, nằm trọn trong từng năm(cách >= gap ngày).
    Trả về danh sách (start, length)."""
    n = len(years)
    episodes = []
    for y in np.repeat(np.unique(years), per_year):
        idx = np.flatnonzero(years == y)
        lo, hi = idx[0], idx[-1]
        length = int(rng.integers(length_range[0], length_range[1] + 1))
        for _ in range(max_tries):
            start = int(rng.integers(lo, hi - length + 2))
            a, b = max(start - gap, 0), min(start + length + gap, n)
            if not occupied[a:b].any():
                occupied[start:start + length] = True
                labels[start:start + length] = fault
                episodes.append((start, length))
                break
    return episodes


def free_days(occupied, gap):
    """Ngày còn trống và không nằm sát đợt lỗi nào (giãn vùng đã dùng thêm `gap` ngày mỗi bên)."""
    blocked = occupied.copy()
    for k in range(1, gap + 1):
        blocked[k:] |= occupied[:-k]
        blocked[:-k] |= occupied[k:]
    return np.flatnonzero(~blocked)


def place_single_days(fault, rate, occupied, labels, rng, gap):
    """Chọn ngẫu nhiên round(rate * số ngày) ngày trống cho lỗi một ngày."""
    candidates = free_days(occupied, gap)
    k = min(int(round(rate * len(occupied))), len(candidates))
    days = np.sort(rng.choice(candidates, size=k, replace=False))
    occupied[days] = True
    labels[days] = fault
    return days


# Sinh dữ liệu nhiễu cho một trạm
def make_station(g, cfg, rng, has_drift):
    station = g["station_id"].iat[0]
    n = len(g)
    years = g["event_time"].dt.year.to_numpy()
    true = g["river_level_m"].to_numpy(dtype=float)
    gap = cfg["placement"]["min_gap_days"]
    tries = cfg["placement"]["max_tries"]

    occupied = np.zeros(n, dtype=bool)
    labels = np.full(n, "none", dtype=object)
    fault_id = np.full(n, None, dtype=object)

    # Đặt lỗi dài ngày trước và các lỗi ngắn ngày vào chỗ trống
    long_eps = {}
    order = (["drift"] if has_drift else []) + ["dropout", "stuck"]
    for fault in order:
        c = cfg[fault]
        long_eps[fault] = place_episodes(fault, c["per_station_per_year"], c["length_days"], years, occupied, labels, rng, gap, tries)
    spike_days = place_single_days("spike", cfg["spike"]["rate"], occupied, labels, rng, gap)
    missing_days = place_single_days("missing", cfg["missing"]["rate"], occupied, labels, rng, gap)

    # Nhiễu nền Gauss cho mọi ngày: sigma theo chất lượng của từng ngày
    sigma = cfg["gaussian"]["sigma_factor"] * (1.0 - g["data_quality_score"].to_numpy(dtype=float))
    noisy = true + rng.normal(0.0, 1.0, size=n) * sigma

    # áp từng loại lỗi
    for k, (s, length) in enumerate(long_eps.get("drift", [])):
        lo_m, hi_m = cfg["drift"]["max_offset_m"]
        offset = rng.uniform(lo_m, hi_m) * rng.choice([-1.0, 1.0])
        noisy[s:s + length] += offset * np.arange(1, length + 1) / length   # lệch dần 0 -> offset
        fault_id[s:s + length] = f"{station}_drift_{k:02d}"

    for k, (s, length) in enumerate(long_eps["stuck"]):
        noisy[s:s + length] = noisy[s - 1] if s > 0 else noisy[s]           # lặp giá trị ngay trước đợt
        fault_id[s:s + length] = f"{station}_stuck_{k:02d}"

    lo_m, hi_m = cfg["spike"]["magnitude_m"]
    mag = rng.uniform(lo_m, hi_m, size=len(spike_days))
    sign = rng.choice([-1.0, 1.0], size=len(spike_days))
    neg_cap = cfg["spike"]["max_negative_frac"] * true[spike_days]
    mag = np.where(sign < 0, np.minimum(mag, neg_cap), mag)                  # spike âm không xuống dưới 0
    noisy[spike_days] += sign * mag
    for k, d in enumerate(spike_days):
        fault_id[d] = f"{station}_spike_{k:03d}"

    for k, (s, length) in enumerate(long_eps["dropout"]):
        noisy[s:s + length] = np.nan
        fault_id[s:s + length] = f"{station}_dropout_{k:02d}"
    noisy[missing_days] = np.nan
    for k, d in enumerate(missing_days):
        fault_id[d] = f"{station}_missing_{k:03d}"

    noisy = np.where(np.isnan(noisy), np.nan, np.maximum(noisy, 0.0))      # mực nước không âm

    out = g[["station_id", "event_time", "river_level_m", "flood_event_occurred",
             "rainfall_mm", "soil_moisture_percent", "monsoon_season"]].copy()
    out["level_noisy"] = noisy
    out["fault_type"] = labels
    out["fault_id"] = fault_id
    return out


def generate(df, cfg):
    seed = cfg["seed"]
    stations = sorted(df["station_id"].unique())
    drift_stations = set(np.random.default_rng(seed).choice(stations, size=cfg["drift"]["n_stations"], replace=False))
    parts = []
    for i, st in enumerate(stations):
        rng = np.random.default_rng([seed, i])          # seed riêng mỗi trạm: kết quả không phụ thuộc thứ tự
        parts.append(make_station(df[df["station_id"] == st], cfg, rng, st in drift_stations))
    return pd.concat(parts, ignore_index=True), sorted(drift_stations)


# Tách thành bản tin cảm biến và ground truth
def split_outputs(noisy, version):
    noisy = noisy.sort_values(["station_id", "event_time"]).reset_index(drop=True)
    noisy["message_id"] = noisy["station_id"] + "_" + noisy["event_time"].dt.strftime("%Y-%m-%d")
    noisy["rainfall_forecast_next"] = noisy.groupby("station_id")["rainfall_mm"].shift(-1)

    readings = noisy[["message_id", "station_id", "event_time", "rainfall_mm", "rainfall_forecast_next",
                      "soil_moisture_percent", "monsoon_season", "level_noisy"]].rename(
        columns={"level_noisy": "water_level_m"})

    truth = noisy[["message_id", "station_id", "event_time", "river_level_m", "level_noisy",
                   "fault_type", "fault_id", "flood_event_occurred"]].rename(
        columns={"river_level_m": "level_true"})
    truth["noise_version"] = version
    return readings, truth


# Kiểm tra kết quả (đối chiếu với CONTRACT mục 5, 6.1)
def report(truth, drift_stations):
    n = len(truth)
    print(f"\nSố dòng: {n:,} | trùng khóa (station_id, event_time): "
          f"{truth.duplicated(['station_id', 'event_time']).sum()}")
    print(f"Trạm có drift ({len(drift_stations)}): {', '.join(drift_stations)}")

    pct = truth["fault_type"].value_counts(normalize=True).mul(100).round(2)
    print("\nTỷ lệ ngày theo fault_type (%):")
    print(pct.to_string())
    print(f"Tổng bất thường: {100 - pct.get('none', 0):.2f}% (mục tiêu 8-12%)")

    test = truth[truth["event_time"].dt.year >= TEST_START_YEAR]
    ep = test.dropna(subset=["fault_id"]).groupby("fault_type")["fault_id"].nunique()
    print(f"\nSố đợt lỗi trong tập test (>= {TEST_START_YEAR}):")
    print(ep.to_string())

    is_null = truth["level_noisy"].isna()
    is_gap = truth["fault_type"].isin(["missing", "dropout"])
    print("\nKiểm tra:")
    print(f"  null đúng khi và chỉ khi missing/dropout : {(is_null == is_gap).all()}")
    print(f"  mực nước nhiễu không âm                   : {(truth['level_noisy'].dropna() >= 0).all()}")
    ok = truth["fault_type"] == "none"
    resid = truth.loc[ok, "level_noisy"] - truth.loc[ok, "level_true"]
    print(f"  độ lệch ngày 'none': mean={resid.mean():.3f} m, std={resid.std():.3f} m (kỳ vọng ~0 và ~0.36)")


# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Sinh dữ liệu cảm biến nhiễu + ground truth")
    ap.add_argument("--config", default=DEFAULT_CONFIG)
    ap.add_argument("--station", help="Chỉ chạy thử 1 trạm, in kết quả, KHÔNG ghi file")
    args = ap.parse_args()

    cfg = load_config(args.config)
    print(f"Cấu hình: {args.config} (version {cfg['version']}, seed {cfg['seed']})")
    df = load_raw(cfg["input_csv"])
    print(f"Đọc {len(df):,} dòng, {df['station_id'].nunique()} trạm")

    noisy, drift_stations = generate(df, cfg)
    readings, truth = split_outputs(noisy, cfg["version"])

    if args.station:
        t = truth[truth["station_id"] == args.station]
        report(t, [s for s in drift_stations if s == args.station])
        print("\nVí dụ các ngày có lỗi:")
        print(t[t["fault_type"] != "none"].head(15).to_string(index=False))
        return

    report(truth, drift_stations)
    out = Path(cfg["output_dir"])
    out.mkdir(parents=True, exist_ok=True)
    readings.to_parquet(out / "readings.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    truth.to_parquet(out / "ground_truth.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    print(f"\nĐã ghi: {out / 'readings.parquet'}, {out / 'ground_truth.parquet'}")


if __name__ == "__main__":
    main()