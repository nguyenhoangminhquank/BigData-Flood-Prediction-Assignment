# Module Học máy & Dự báo Tầng Gold (`ml/`)

**Phụ trách:** Thành viên 3 (TV3)  
**Công nghệ:** Thuần PySpark & Spark MLlib (Spark 3.5.3), tương thích chạy trực tiếp trong cụm Docker của dự án (`floodprediction/spark:3.5.3`).

Module này đảm nhận toàn bộ **Giai đoạn 4** (Feature Engineering, huấn luyện & đánh giá mô hình cho Kịch bản A/B, chọn ngưỡng cảnh báo) và cung cấp giao diện inference cho **tầng Gold** của luồng Spark Structured Streaming (ghi bảng `predictions`, `flood_alerts` và phát cảnh báo sang topic Kafka `flood-alerts` theo `CONTRACT.md`).

---

## 1. Cấu trúc thư mục `ml/`

```text
ml/
├── README.md                    # Tài liệu hướng dẫn sử dụng & kiểm chứng (file này)
├── __init__.py
├── config.py                    # Đường dẫn, tên cột chuẩn CONTRACT, mốc chia thời gian, seed=42
├── features.py                  # Đọc raw/noisy/silver, tạo đặc trưng Window, chia Train/Val/Test
├── metrics.py                   # Chỉ số thủy văn/khí tượng (RMSE, NSE, RMSE_top5%, PR-AUC, CSI...) & chọn ngưỡng
├── run_stage1_baselines.py      # Đánh giá Baseline (Persistence, Climatology) & kiểm chứng dữ liệu
├── train_models.py              # Huấn luyện Linear, GBT, Logistic, RF cho Kịch bản A & B; lưu PipelineModel
├── plot_reports.py              # Vẽ biểu đồ PR-curve, Feature Importance, Thực tế vs. Dự báo
├── inference.py                 # Module tầng Gold (`FloodPredictor`, ghi PostgreSQL idempotent & Kafka)
├── test_inference_docker.py     # Script smoke test chạy trực tiếp trong container `spark-master`
├── artifacts/
│   ├── thresholds.yaml          # Cấu hình model tốt nhất & ngưỡng cảnh báo đã chốt trên Validation
│   └── models/                  # Các Spark `PipelineModel` đã đóng gói sẵn (Imputer + Assembler + Model)
│       ├── reg_scenario_A/      # GBTRegressor (Kịch bản A)
│       ├── clf_scenario_A/      # RandomForestClassifier (Kịch bản A)
│       ├── reg_scenario_B/      # LinearRegression (Kịch bản B)
│       └── clf_scenario_B/      # RandomForestClassifier (Kịch bản B)
└── reports/
    ├── stage1_*.csv             # Kết quả Baseline (Val & Test)
    ├── stage2_*.csv             # Kết quả mô hình (noise=0% và noise=±20%), Explainability, PR-curves
    └── figures/                 # Bộ biểu đồ PNG phục vụ báo cáo
```

---

## 2. Thiết kế bài toán & Những việc đã thực hiện

### 2.1. Dữ liệu & Kỷ luật chống rò rỉ
- **Chia tập theo trục thời gian** (dựa trên năm của ngày được dự báo $t+1$, không chia ngẫu nhiên):
  - **Train (2000–2018):** `346.650` dòng (`7.390` ngày ngập — `2,132%`).
  - **Validation (2019–2021):** `54.800` dòng (`1.208` ngày ngập — `2,204%`) — dùng để tinh chỉnh tham số và chốt ngưỡng cảnh báo.
  - **Test (2022–2024):** `54.800` dòng (`1.291` ngày ngập — `2,356%`) — chỉ dùng để đánh giá cuối cùng.
- **Loại bỏ rò rỉ nhãn:** Xóa `flood_risk_score` và `severity_level` ngay tại bước đọc dữ liệu.
- **Kiểm chứng `monsoon_season` (Chốt Mục #1 `CONTRACT.md`):** Dữ liệu gốc có `monsoon_season = 1` tuyệt đối từ tháng 6 đến tháng 10 và `0` ở các tháng còn lại trên cả 50 trạm. `ml/inference.py` hỗ trợ cả nhận trực tiếp từ `sensor-raw` lẫn tự suy ra từ `event_time` nếu thiếu.
- **Xử lý mất cân bằng lớp (~2,2% ngập):** Sử dụng `weightCol` cân bằng lớp tính riêng trên tập Train (`w0 = 0,5109`, `w1 = 23,4540`).

### 2.2. Đặc trưng & Hai kịch bản đối chiếu
- **Kịch bản A (10 đặc trưng thuần quá khứ tính đến ngày $t$):** `rainfall_mm`, `rain_lag_1`, `rain_lag_2`, `rain_sum_3d`, `rain_sum_7d`, `level_t`, `level_lag_1`, `soil_moisture_percent`, `month`, `monsoon_season`.
- **Kịch bản B (11 đặc trưng — bài toán chính):** Kịch bản A + `rainfall_forecast_next` (lượng mưa dự báo ngày $t+1$). Đánh giá trên cả hai mức: dự báo mưa hoàn hảo (`noise = 0%`, giới hạn trên) và giả lập sai số khí tượng (`noise = ±20%`).
- **Đóng gói chuẩn Production:** Mọi mô hình đều được bọc trong `Pipeline(Imputer(median) -> VectorAssembler -> Model)` nhằm xử lý an toàn giá trị `null` khi chạy trên luồng streaming hoặc dữ liệu cảm biến nhiễu. Với các mô hình cây (`GBTRegressor`, `RandomForestClassifier`), thiết lập `maxBins=256` (thay vì mặc định `32` của Spark) để phân giải được phần đuôi cực đoan (~2% ngày lũ lớn).

---

## 3. Tóm tắt kết quả thực nghiệm (Tập Test: 2022–2024)

### 3.1. Bài toán Hồi quy — Dự báo mực nước ngày $t+1$

| Kịch bản | Mô hình | Nhiễu mưa $t+1$ | RMSE (m) | MAE (m) | $R^2$ (NSE) | RMSE top 5% đỉnh lũ (m) |
|---|---|---:|---:|---:|---:|---:|
| Baseline | Persistence (ngày mai = hôm nay) | — | 7,3281 | 2,0668 | -0,5732 | 23,2566 |
| Baseline | Climatology (TB theo trạm × tháng) | — | 5,1666 | 1,5581 | 0,2180 | 22,0573 |
| **A** | Linear Regression | — | 5,2423 | 1,6111 | 0,1949 | 22,3900 |
| **A** | **GBT Regressor** *(đã lưu)* | — | **5,1925** | **1,5958** | **0,2101** | **22,0646** |
| **B** | **Linear Regression** *(đã lưu)* | 0% | **1,5017** | 0,7754 | **0,9339** | **5,6018** |
| **B** | GBT Regressor (`maxBins=256`) | 0% | 1,9240 | **0,7209** | 0,8916 | 7,9653 |
| **B** | Linear Regression | ±20% | 1,6505 | 0,8187 | 0,9202 | 6,2596 |
| **B** | GBT Regressor (`maxBins=256`) | ±20% | 2,0318 | 0,7517 | 0,8791 | 8,4422 |

### 3.2. Bài toán Phân loại — Dự báo nguy cơ ngập ngày $t+1$
Ngưỡng cảnh báo được chọn trên đường cong **Precision-Recall của tập Validation** theo tiêu chí: đạt `Recall >= 0,90` với `Precision` cao nhất, sau đó khóa cố định để chấm trên tập Test.

| Kịch bản | Mô hình | Nhiễu mưa $t+1$ | Ngưỡng (Val) | Recall (POD) | Precision | FAR | F1 | CSI | PR-AUC |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Baseline | Persistence | — | — | 0,0682 | 0,0682 | 0,9318 | 0,0682 | 0,0353 | — |
| **A** | Logistic Regression | — | 0,623647 | 0,9078 | 0,0669 | 0,9331 | 0,1247 | 0,0665 | 0,0729 |
| **A** | **Random Forest** *(đã lưu)* | — | 0,752209 | 0,8877 | 0,0850 | 0,9150 | 0,1552 | 0,0841 | **0,0823** |
| **B** | Logistic Regression | 0% | 0,612647 | 0,8792 | 0,9956 | 0,0044 | 0,9338 | 0,8758 | 0,9319 |
| **B** | **Random Forest** *(đã lưu)* | 0% | **0,958891** | **0,8830** | **1,0000** | **0,0000** | **0,9379** | **0,8830** | **0,9684** |
| **B** | Logistic Regression | ±20% | 0,560874 | 0,8877 | 0,9679 | 0,0321 | 0,9261 | 0,8623 | 0,9285 |
| **B** | Random Forest | ±20% | 0,966662 | 0,8830 | 1,0000 | 0,0000 | 0,9379 | 0,8830 | 0,9557 |

### 3.3. Nhận xét chính rút ra
1. **Hạn chế của chuỗi thời gian thuần túy (Kịch bản A):** Do mực nước ngày $t+1$ trong tập dữ liệu mô phỏng gần như không phụ thuộc ngày $t$ (Persistence $R^2 = -0,57$), mọi mô hình ở Kịch bản A chỉ học được xu hướng mùa vụ ($R^2 \approx 0,21$, PR-AUC $\approx 0,08$).
2. **Sức mạnh và độ bền vững của Kịch bản B:** Bổ sung dự báo mưa ngày $t+1$ đưa $R^2$ lên `0,89–0,93` và PR-AUC lên `0,968` (Validation `0,972`). Khi cộng sai số dự báo thời tiết `±20%`, mô hình chỉ suy giảm rất nhẹ ($R^2 = 0,920$, PR-AUC $= 0,956$).
3. **So sánh Linear Regression vs. GBT Regressor:** GBT dự báo sát hơn trên ngày thường (`MAE = 0,72 m` so với `0,78 m`), nhưng bị giới hạn không ngoại suy được ở các đỉnh lũ cực đoan `> 100 m`, khiến `LinearRegression` thắng về `RMSE_top5%` (`5,60 m` so với `7,97 m`).

---

## 4. Hướng dẫn tự kiểm chứng & tích hợp cho Thành viên

> **Lưu ý chung sau khi `git pull`:** Vì `docker-compose.yml` đã thêm bind-mount `./ml:/opt/app/ml` cho `spark-master` và `spark-worker`, hãy chạy lại:
> ```bash
> docker compose up -d
> ```
> Đảm bảo file `data/raw/station_daily_data_full.csv` đã nằm trong thư mục `data/raw/` (không cần cài thêm PySpark trên máy cá nhân để chạy kiểm chứng).

### 4.1. Dành cho TV1 (Streaming Pipeline, Kafka & PostgreSQL)

#### Bước 1: Tự chạy smoke test kiểm chứng `PipelineModel` và bản tin Kafka trong Docker
Chạy trực tiếp trên cụm Spark Docker (giống nhau trên cả PowerShell lẫn Ubuntu):

```bash
# Kiểm tra container đã nhận thư mục model và file cấu hình ngưỡng
docker exec spark-master ls -la /opt/app/ml/artifacts

# Chạy smoke test: nạp PipelineModel, tính dự báo (A & B), ghi Parquet thử và bắn 10 mẫu cảnh báo vào topic `sandbox`
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/ml/test_inference_docker.py --send-sandbox
```

Kiểm tra bản tin JSON 6 trường đã lên topic `sandbox` (hoặc xem tại Kafka UI `http://localhost:8085`):

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic sandbox \
  --from-beginning --max-messages 5 \
  --property print.key=true --property print.partition=true
```

*(Sau khi bảng `stations` trong PostgreSQL đã được nạp đủ 50 trạm, TV1 có thể kiểm thử luôn hàm ghi idempotent vào `predictions` và `flood_alerts` bằng cách thêm cờ `--write-pg`:)*
```bash
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/ml/test_inference_docker.py --write-pg
```

Xóa thư mục test tạm sau khi kiểm chứng xong:
```bash
docker exec spark-master rm -rf /opt/app/data/lake/_gold_smoke_test
```

#### Bước 2: Cách nhúng `FloodPredictor` vào job tầng Gold trong `streaming/`
Module `ml/inference.py` đã đóng gói sẵn toàn bộ logic tầng Gold:
- **Khởi tạo 1 lần ở Driver** (ngoài `foreachBatch`):
  ```python
  import sys
  sys.path.insert(0, "/opt/app")
  from ml.inference import (
      FloodPredictor,
      compute_gold_features,
      get_pg_config_from_env,
      write_predictions_to_pg,
      write_alerts_to_pg,
      write_alerts_to_kafka,
  )

  predictor = FloodPredictor(scenarios=("A", "B"))
  pg_cfg = get_pg_config_from_env()
  ```
- **Gọi trong mỗi `foreachBatch(silver_df, batch_id)`:**
  - `silver_df` cần có đủ lịch sử 7 ngày gần nhất theo từng `station_id` (hoặc đã có sẵn 11 cột đặc trưng ở `ml/config.py`) để tính `rain_sum_7d`, `rain_lag_1..2`, `level_lag_1`.
  - Gọi `gold_in = compute_gold_features(silver_df, level_col="level_filtered")` (nếu chưa tính feature trong state).
  - Chạy dự đoán & xuất kết quả:
    ```python
    predictions_df, alerts_df = predictor.predict(gold_in, scenarios=("A", "B"))

    # 1. Ghi Parquet tầng Gold chia partition theo basin
    predictions_df.write.mode("append").partitionBy("basin").parquet("/opt/app/data/lake/gold")

    # 2. Ghi idempotent vào PostgreSQL (ON CONFLICT DO NOTHING)
    write_predictions_to_pg(predictions_df, pg_cfg)
    write_alerts_to_pg(alerts_df, pg_cfg)

    # 3. Phát cảnh báo sang topic `flood-alerts` (key = station_id, 6 trường chuẩn CONTRACT 4.1)
    write_alerts_to_kafka(alerts_df, bootstrap_servers="kafka:9092", topic="flood-alerts")
    ```
- **Lưu ý mốc thời gian:** `predictor.predict()` đã tự động cộng `+ INTERVAL 1 DAY` vào `event_time` đầu ra để đúng quy ước `CONTRACT.md` mục 4.1 & 8.1 (`event_time` = ngày được dự báo $t+1$).

---

### 4.2. Dành cho TV2 (Kalman Filter & Grafana Dashboard)

#### 1. Chạy đối chứng hiệu quả lọc Kalman (Trước vs. Sau lọc)
Ngay khi có dữ liệu Parquet tại `data/noisy/` (chứa cột `station_id`, `event_time`, `level_noisy` theo `CONTRACT.md` mục 5) và `data/lake/silver/` (chứa `station_id`, `event_time`, `level_filtered` theo `CONTRACT.md` mục 7), chạy 2 lệnh sau để tự động xuất bảng so sánh RMSE, NSE, PR-AUC, CSI trước và sau lọc Kalman vào `ml/reports/`:

```bash
# Trên dữ liệu cảm biến nhiễu chưa lọc
python -m ml.train_models --source noisy --forecast-noise 0.0

# Trên dữ liệu đã lọc Kalman (tầng Silver) + cập nhật model chính thức cho luồng Streaming
python -m ml.train_models --source silver --forecast-noise 0.0 --save-models
```

#### 2. Nguồn dữ liệu & Mẫu câu SQL cho Grafana Dashboard
Tầng Gold ghi kết quả vào 2 bảng PostgreSQL (user `grafana_reader` đã có quyền `SELECT`). Lưu ý `event_time` ở 2 bảng này là **ngày $t+1$ được dự báo** và dữ liệu có cả 2 kịch bản (`scenario = 'A'` hoặc `'B'`):

- **Panel Time Series — So sánh mực nước đã lọc và mực nước dự báo (Kịch bản B):**
  ```sql
  SELECT
      r.event_time AS "time",
      r.level_raw AS "Mực nước thô (nhiễu)",
      r.level_filtered AS "Mực nước đã lọc (Kalman)",
      p.level_pred AS "Mực nước dự báo (Kịch bản B)"
  FROM sensor_readings r
  LEFT JOIN predictions p
         ON r.station_id = p.station_id
        AND r.event_time = p.event_time
        AND p.scenario = 'B'
  WHERE r.station_id = '$station_id'
    AND $__timeFilter(r.event_time)
  ORDER BY r.event_time;
  ```

- **Panel Table — Danh sách cảnh báo ngập mới nhất (`flood_alerts`):**
  ```sql
  SELECT
      a.event_time AS "Ngày dự báo ngập",
      a.station_id AS "Mã trạm",
      s.station_name AS "Tên trạm",
      s.basin AS "Lưu vực",
      a.scenario AS "Kịch bản",
      ROUND((a.flood_prob * 100)::numeric, 2) AS "Xác suất ngập (%)",
      ROUND((a.threshold * 100)::numeric, 2) AS "Ngưỡng (%)"
  FROM flood_alerts a
  JOIN stations s ON a.station_id = s.station_id
  WHERE a.scenario = 'B'
    AND $__timeFilter(a.event_time)
  ORDER BY a.event_time DESC, a.flood_prob DESC
  LIMIT 50;
  ```

---

## 5. Tái lập toàn bộ quá trình huấn luyện (Tùy chọn)

Model đã được huấn luyện sẵn trong `ml/artifacts/models/` (cố định `seed=42`). Nếu muốn tự huấn luyện lại từ đầu (khuyên chạy trong Linux/WSL2 với Python 3.11 + Java 17 và `pyspark==3.5.3` để tận dụng toàn bộ CPU/RAM):

```bash
# Cài thêm gói phục vụ huấn luyện local & vẽ biểu đồ
pip install pyspark==3.5.3 numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0 pyyaml==6.0.2 matplotlib

# 1. Chạy Baseline (Persistence, Climatology)
python -m ml.run_stage1_baselines

# 2. Huấn luyện Kịch bản A & B (noise=0%) và lưu PipelineModel + thresholds.yaml
python -m ml.train_models --source raw --forecast-noise 0.0 --save-models

# 3. Chạy thí nghiệm độ nhạy sai số dự báo mưa ±20%
python -m ml.train_models --source raw --forecast-noise 0.2

# 4. Xuất lại bộ 3 biểu đồ PNG vào ml/reports/figures/
python -m ml.plot_reports --tag raw_noise0
```