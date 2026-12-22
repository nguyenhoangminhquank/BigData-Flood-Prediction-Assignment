import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from common import kalman, noise
from ml_dl.config import (
    DATA_NOISY_FILE,
    DATA_RAW_CSV,
    DATA_SILVER_LOCAL_FILE,
    PROJECT_ROOT,
    TEST_START_YEAR,
)
from ml_dl.dataset import detect_csv_sep


def prepare_noisy_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Chạy đúng module common/noise.py của nhóm để sinh readings.parquet & ground_truth.parquet."""
    cfg_path = PROJECT_ROOT / "common" / "noise_config.yaml"
    cfg = noise.load_config(str(cfg_path))

    sep = detect_csv_sep(DATA_RAW_CSV)
    if sep == ";":
        raw_df = noise.load_raw(str(DATA_RAW_CSV))
    else:
        # Chuyển tạm sang sep=";" và MM/DD/YYYY để gọi đúng noise.load_raw mà không sửa code TV1
        df_tmp = pd.read_csv(DATA_RAW_CSV, low_memory=False)
        dt = pd.to_datetime(df_tmp["date"], format="%Y-%m-%d", errors="coerce")
        if dt.isna().any():
            dt = dt.fillna(pd.to_datetime(df_tmp["date"], format="%m/%d/%Y", errors="coerce"))
        df_tmp["date"] = dt.dt.strftime("%m/%d/%Y")
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False, encoding="utf-8") as tmp:
            tmp_path = Path(tmp.name)
            df_tmp.to_csv(tmp, sep=";", index=False)
        try:
            raw_df = noise.load_raw(str(tmp_path))
        finally:
            tmp_path.unlink(missing_ok=True)

    print(f"[1/2] Sinh dữ liệu nhiễu (version={cfg['version']}, seed={cfg['seed']})...")
    noisy_df, drift_stations = noise.generate(raw_df, cfg)
    readings, truth = noise.split_outputs(noisy_df, cfg["version"])

    out_dir = DATA_NOISY_FILE.parent
    out_dir.mkdir(parents=True, exist_ok=True)
    readings.to_parquet(DATA_NOISY_FILE, index=False)
    truth.to_parquet(out_dir / "ground_truth.parquet", index=False)
    print(f"      Đã lưu: {DATA_NOISY_FILE} ({len(readings):,} dòng) | drift stations: {len(drift_stations)}")
    return readings, truth


def prepare_silver_data(readings: pd.DataFrame, truth: pd.DataFrame) -> pd.DataFrame:
    """Chạy đúng hàm filter_station của common/kalman.py cho 50 trạm và đối soát RMSE."""
    params_path = PROJECT_ROOT / "common" / "kalman_params.json"
    kcfg = kalman.KalmanConfig.from_json(str(params_path))

    print(f"[2/2] Lọc Kalman 50 trạm bằng {params_path.name}...")
    readings = readings.sort_values(["station_id", "event_time"]).reset_index(drop=True)

    parts = []
    for _, grp in readings.groupby("station_id", sort=True):
        res = kalman.filter_station(grp.copy(), kcfg)
        out_grp = res[0] if isinstance(res, tuple) else res
        parts.append(out_grp)

    silver_df = pd.concat(parts, ignore_index=True)
    DATA_SILVER_LOCAL_FILE.parent.mkdir(parents=True, exist_ok=True)
    silver_df.to_parquet(DATA_SILVER_LOCAL_FILE, index=False)
    print(f"      Đã lưu: {DATA_SILVER_LOCAL_FILE} ({len(silver_df):,} dòng)")

    # Đối soát nhanh RMSE tập Test (2022-2024) với Slide 8 (kỳ vọng ~0.422 m trên ngày có số đo)
    merged = silver_df.merge(
        truth[["message_id", "level_true", "level_noisy", "fault_type"]],
        on="message_id",
        how="inner",
    )
    merged["event_time"] = pd.to_datetime(merged["event_time"], utc=True)
    test_m = merged[merged["event_time"].dt.year >= TEST_START_YEAR]
    obs_m = test_m[test_m["level_noisy"].notna()]

    rmse_obs = float(np.sqrt(np.mean((obs_m["level_filtered"] - obs_m["level_true"]) ** 2)))
    rmse_all = float(np.sqrt(np.mean((test_m["level_filtered"] - test_m["level_true"]) ** 2)))
    print(f"      [Đối soát Test 2022-2024] RMSE ngày có đo = {rmse_obs:.4f} m | mọi ngày = {rmse_all:.4f} m")
    return silver_df


def main():
    readings, truth = prepare_noisy_data()
    prepare_silver_data(readings, truth)


if __name__ == "__main__":
    main()