from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_RAW_CSV = PROJECT_ROOT / "data" / "raw" / "station_daily_data_full.csv"
DATA_NOISY_FILE = PROJECT_ROOT / "data" / "noisy" / "v1" / "readings.parquet"
DATA_SILVER_DIR = PROJECT_ROOT / "data" / "lake" / "silver"
DATA_SILVER_LOCAL_FILE = PROJECT_ROOT / "data" / "lake" / "silver_batch.parquet"

DL_DIR = PROJECT_ROOT / "ml_dl"
ARTIFACTS_DIR = DL_DIR / "artifacts"
REPORTS_DIR = DL_DIR / "reports"

# Quy ước chung theo CONTRACT.md
SEED = 42
SEQ_LEN = 7  # Giữ đúng cửa sổ 7 ngày [t-6..t] để khớp hạ tầng lịch sử hiện tại

TRAIN_END_YEAR = 2018
VAL_START_YEAR = 2019
VAL_END_YEAR = 2021
TEST_START_YEAR = 2022

LEAKAGE_COLS = ["flood_risk_score", "severity_level"]

# 1. Đặc trưng dạng bảng cho Residual MLP (khớp 100% Spark MLlib)
TABULAR_FEATURES_A = [
    "rainfall_mm",
    "rain_lag_1",
    "rain_lag_2",
    "rain_sum_3d",
    "rain_sum_7d",
    "level_t",
    "level_lag_1",
    "soil_moisture_percent",
    "month",
    "monsoon_season",
]
TABULAR_FEATURES_B = TABULAR_FEATURES_A + ["rainfall_forecast_next"]

# 2. Nhánh chuỗi quá khứ [t-6..t] (chỉ dùng cột có sẵn trong sensor_readings + lịch)
PAST_SEQ_FEATURES = [
    "rainfall_mm",
    "level_input",
    "sin_month",
    "cos_month",
    "monsoon_season",
]

# 3. Nhánh hiện tại (ngày t) & tương lai đã biết (ngày t+1) cho Bi-GRU và TFT
CONTEXT_FEATURES_A = [
    "soil_moisture_percent",
    "sin_month_next",
    "cos_month_next",
    "monsoon_next",
]
CONTEXT_FEATURES_B = CONTEXT_FEATURES_A + ["rainfall_forecast_next"]

# Mốc kết quả Spark MLlib trên Silver (Test 2022-2024) để đối chiếu tự động
MLLIB_SILVER_BENCHMARK = {
    "regression_B_noise0": [
        {"Model": "LinearRegression (MLlib)", "RMSE": 1.502, "MAE": 0.775, "R2_NSE": 0.934, "RMSE_top5pct": 5.61},
        {"Model": "GBTRegressor (MLlib)", "RMSE": 1.923, "MAE": 0.721, "R2_NSE": 0.892, "RMSE_top5pct": 7.96},
    ],
    "classification_B_noise0": [
        {"Model": "RandomForest (MLlib)", "TP": 1148, "FP": 0, "FN": 143, "Recall_POD": 0.889, "Precision": 1.000, "CSI": 0.889, "PR_AUC": 0.968},
    ],
}