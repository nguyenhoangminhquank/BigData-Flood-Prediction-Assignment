# Ghi chú tích hợp module `ml/` (TV1 → TV3)

Ngày: 06/12/2026 · Áp dụng cùng **CONTRACT v0.4** (mục 2.4, 4.1, 5, 7.1)

---

## 1. Kết quả TV1 kiểm thử trên cụm Docker

| Hạng mục | Kết quả |
|---|---|
| Baseline (`run_stage1_baselines.py`) chạy lại trên dữ liệu raw | ✅ Khớp README của TV3 đến 4 chữ số thập phân (số dòng, số ngày ngập, RMSE, R², POD, CSI) |
| Nạp 4 `PipelineModel` + dự báo A/B trên cụm (`test_inference_docker.py`) | ✅ Sau khi sửa lỗi checksum (mục 2) |
| Gửi cảnh báo vào Kafka (`--send-sandbox`) | ✅ Key `station_id`, đúng 6 trường, `event_time` = t+1, ngưỡng khớp `thresholds.yaml` |
| Ghi PostgreSQL (`--write-pg`) | ⏸ Chờ seed bảng `stations` (TV1, bước Producer) |
| Huấn luyện lại (`train_models.py`) trên cụm | ⛔ `OutOfMemoryError`. Đã thống nhất: huấn luyện trên máy cá nhân (mục 4) |
| `compute_gold_features` dùng được trong luồng | ✅ Không cần nhãn t+1, dùng `rainfall_forecast_next` có sẵn trong bản tin, tự suy ra `monsoon_season` khi thiếu |

---

## 2. Thay đổi TV1 đã làm liên quan đến `ml/`

1. **`.gitattributes`** thêm `ml/artifacts/** binary`.
   Lý do: Git trên Windows đổi LF→CRLF trong file metadata của mô hình, Spark kiểm tra checksum (`.crc`) và báo `ChecksumException`. **Khi xử lý xung đột merge, không xóa dòng này.**
2. **`ml/features.py`, hàm `create_local_spark`:** chỉ đặt `local[*]`, `driver.memory 4g`, `timeZone`, `shuffle.partitions` khi chạy bằng `python` trực tiếp. Khi chạy bằng `spark-submit` (trên cụm) thì dùng cấu hình của cụm. Tên hàm và cách gọi **không đổi**, các script khác không phải sửa. Xem mục 4.3.
3. **CONTRACT v0.4:**
   - topic `flood-alerts` chỉ phát kịch bản B;
   - ground truth có thêm `flood_event_occurred`;
   - dữ liệu nhiễu có đúng 1 dòng/ngày, lỗi mất số liệu là `null`;
   - thêm mục 7.1 (giao diện module ML, kiểm thử chấp nhận).

---

## 3. Việc cần TV3 xử lý

### 3.1. Tối thiểu (trước khi TV2 làm dashboard)

| # | Việc | Ghi chú |
|---|---|---|
| 1 | Kiểm tra tên cột tên trạm trong câu SQL dashboard ở `ml/README.md` (`s.station_name`) | Đối chiếu với bảng `stations` thật: `\d stations` trong `psql`. TV1 sẽ thống nhất tên cột này ở CONTRACT mục 10, việc số 7 |
| 2 | Sửa hướng dẫn trong `ml/README.md` theo mục 4 bên dưới | Bỏ đoạn yêu cầu TV2 tự chạy `train_models.py`; lệnh Docker cần `-w /opt/app -e PYTHONPATH=/opt/app` |

### 3.2. Cân nhắc trong tương lai (không chặn ai)

| # | Việc | Lợi ích |
|---|---|---|
| 3 | Tham số `--source raw\|noisy\|silver` cho `run_stage1_baselines.py` (dùng chung hàm nạp dữ liệu với `train_models.py`) | Baseline tính trên **cùng nguồn** với mô hình khi so sánh dữ liệu nhiễu / đã lọc |
| 4 | Nạp nguồn `noisy`: nối dữ liệu nhiễu với ground truth theo (`station_id`, `event_time`); `level_input = level_noisy`, nhãn lấy từ `level_true` và `flood_event_occurred` (CONTRACT mục 5) | Chạy được thí nghiệm raw / noisy / silver |
| 5 | Baseline **Climatology cho phân loại** (xác suất = tần suất ngập theo trạm × tháng trên train) | Có mốc PR-AUC; dự kiến xấp xỉ Random Forest kịch bản A |
| 6 | Ghi thông tin nguồn gốc vào `thresholds.yaml`: nguồn dữ liệu, phiên bản nhiễu, seed, commit Git, phiên bản Spark, ngày huấn luyện | Biết mô hình đang chạy được tạo từ đâu |
| 7 | Huấn luyện lại trên tầng Silver (`--source silver --save-models`) khi có dữ liệu, so sánh với mô hình hiện tại | Mô hình khớp với dữ liệu thực sự đi vào tầng Gold (`level_filtered`) |
| 8 | Nhiễu dự báo mưa ±20% sinh theo hash (`station_id`, `event_time`) thay cho `F.rand(SEED)` | Kết quả không phụ thuộc số partition, mọi máy ra như nhau |

### 3.3. Nhận xét nên đưa vào báo cáo

- Kịch bản A **không vượt Climatology**: R² 0,210 (GBT) so với 0,218. Chỉ dùng dữ liệu quá khứ thì học máy không thêm giá trị, do dữ liệu giả lập gần như không có quán tính.
- Kịch bản B đạt Precision = 1,0: hệ quả của dữ liệu giả lập (mực nước, nhãn ngập gắn chặt với mưa cùng ngày), không phải rò rỉ nhãn.
- Linear Regression thắng GBT ở đỉnh lũ (`RMSE_top5%`): mô hình cây không ngoại suy được ra ngoài khoảng giá trị đã học.
- FAR trong `metrics.py` là **False Alarm Ratio** = FP/(TP+FP), khác False Alarm Rate.
- Huấn luyện chạy local là đánh đổi do giới hạn phần cứng; phần phân tán thể hiện ở luồng dự báo trên cụm.

---

## 4. Hướng dẫn huấn luyện và kiểm thử

### 4.1. Phân vai

| Việc | Ở đâu | Ai |
|---|---|---|
| Huấn luyện, chọn ngưỡng, xuất biểu đồ | Máy cá nhân Linux/WSL | TV3 |
| Baseline, kiểm thử chấp nhận | Cụm Docker | TV1 hoặc bất kỳ ai |
| Dự báo trong luồng (tầng Gold) | Cụm Docker | Job streaming của TV1, dùng `ml/inference.py` |

### 4.2. Huấn luyện trên máy cá nhân

Yêu cầu: Linux hoặc WSL 2, Python 3.10/3.11, **Java 17**, **`pyspark==3.5.3`** (đúng phiên bản của cụm, nếu khác có thể không nạp được mô hình), RAM trống ≥ 4 GB.

```bash
# Một lần
python3 -m venv .venv-ml && source .venv-ml/bin/activate
pip install pyspark==3.5.3 numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0 pyyaml==6.0.2 matplotlib

# Từ thư mục gốc dự án (để Python thấy package ml)
python -m ml.run_stage1_baselines
python -m ml.train_models --source raw --forecast-noise 0.0 --save-models
python -m ml.train_models --source raw --forecast-noise 0.2
python -m ml.plot_reports --tag raw_noise0
```

Chạy bằng `python` trực tiếp nên `create_local_spark` dùng chế độ local, 4 GB, `timeZone=UTC`.

### 4.3. Chạy trên cụm Docker (máy bất kỳ trong nhóm)

```powershell
# Baseline (job nhẹ, chạy trên worker)
docker exec -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit ml/run_stage1_baselines.py

# Kiểm thử chấp nhận mô hình: nạp model, dự báo A/B, gửi 10 cảnh báo mẫu vào topic sandbox
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/ml/test_inference_docker.py --send-sandbox
```

Chạy bằng `spark-submit` nên `create_local_spark` **không** đặt cấu hình riêng; job dùng `spark://spark-master:7077`, UTC, theo `spark-defaults.conf`. Kiểm tra: http://localhost:8080 có ứng dụng trong *Running Applications*.

Không chạy `train_models.py` trên cụm (thiếu RAM).

### 4.4. Quy trình cập nhật mô hình

1. TV3 huấn luyện trên máy cá nhân với `--save-models`.
2. Commit **cả thư mục** `ml/artifacts/` và `ml/reports/` trên nhánh riêng; kiểm tra `git ls-files --eol ml/artifacts/models/reg_scenario_A/metadata/part-00000` không có `crlf`.
3. TV1 pull nhánh, chạy kiểm thử chấp nhận (mục 4.3). Chạy được mới merge vào `main`.
4. Job streaming khởi động lại để nạp mô hình mới (checkpoint giữ tiến độ, không mất dữ liệu).

### 4.5. Lưu ý khi chạy trong luồng (TV1 xử lý ở tầng Gold)

- `compute_gold_features` tính lag và tổng mưa bằng cửa sổ **theo dòng** của từng trạm. TV1 gộp 7 ngày lịch sử từ `sensor_readings` với dữ liệu mới, gọi hàm, rồi **chỉ dự báo cho dòng mới**.
- Hàm không kiểm tra đủ lịch sử. Dòng đầu chuỗi có lag null (Imputer điền trung vị) và tổng mưa thiếu ngày. TV1 bỏ qua các dòng chưa đủ 6 ngày trước. Tương lai TV3 có thể thêm cột đánh dấu đủ lịch sử để dùng chung.
- Thư viện `ml/` không tạo SparkSession khi được import; job streaming tạo session trước rồi mới import.
