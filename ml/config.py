from pathlib import Path

# Thư mục gốc dự án (tự động nhận diện dù chạy trên WSL2 hay trong /opt/app của Docker)
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_RAW_CSV = PROJECT_ROOT / "data" / "raw" / "station_daily_data_full.csv"
DATA_NOISY_DIR = PROJECT_ROOT / "data" / "noisy"
DATA_SILVER_DIR = PROJECT_ROOT / "data" / "lake" / "silver"

ML_DIR = PROJECT_ROOT / "ml"
ARTIFACTS_DIR = ML_DIR / "artifacts"
REPORTS_DIR = ML_DIR / "reports"

# Quy ước chung theo CONTRACT.md
SEED = 42
TIMEZONE = "UTC"

# Cột gây rò rỉ nhãn — tuyệt đối không đưa vào đặc trưng
LEAKAGE_COLS = ["flood_risk_score", "severity_level"]

# Phân chia theo năm của ngày được dự báo (target_event_time = ngày t+1)
TRAIN_END_YEAR = 2018
VAL_START_YEAR = 2019
VAL_END_YEAR = 2021
TEST_START_YEAR = 2022

# Danh sách đặc trưng chuẩn cho Kịch bản A và B
FEATURES_SCENARIO_A = [
    "rainfall_mm",            # mưa ngày t (lag 0)
    "rain_lag_1",             # mưa ngày t-1
    "rain_lag_2",             # mưa ngày t-2
    "rain_sum_3d",            # tổng mưa 3 ngày [t-2..t]
    "rain_sum_7d",            # tổng mưa 7 ngày [t-6..t]
    "level_t",                # mực nước đã lọc (hoặc thô) ngày t
    "level_lag_1",            # mực nước ngày t-1
    "soil_moisture_percent",  # độ ẩm đất ngày t
    "month",                  # tháng của ngày t (1..12)
    "monsoon_season",         # mùa gió (0/1)
]

FEATURES_SCENARIO_B = FEATURES_SCENARIO_A + [
    "rainfall_forecast_next", # lượng mưa dự báo ngày t+1
]