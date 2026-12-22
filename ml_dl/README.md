# Module Học sâu & Chuỗi thời gian (`ml_dl/`)

**Phụ trách:** Thành viên 3 (TV3)  
**Công nghệ:** Huấn luyện PyTorch GPU (RTX 5080, CUDA 12.8) $\rightarrow$ Đóng gói **ONNX (opset 17)** $\rightarrow$ Suy luận CPU thuần qua `onnxruntime` trong cụm Docker Spark 3.5.3.

Module này mở rộng phần học máy cơ bản (`ml/`) bằng 3 kiến trúc Học sâu / Chuỗi thời gian / Transformer mà **giữ nguyên 100% Schema (`CONTRACT.md`), tầng Bronze và tầng Silver**.

---

## 1. Kiến trúc 3 mô hình & Ràng buộc tương thích hạ tầng

Để tái sử dụng trực tiếp truy vấn lịch sử 6 ngày từ `sensor_readings` mà không sửa cơ sở dữ liệu, đầu vào của các mô hình chuỗi được tách thành 3 nhánh tương thích hoàn toàn với tầng Silver:
- **Nhánh tĩnh (Static Embeddings):** `station_id` (50 trạm), `basin` (10 lưu vực).
- **Nhánh chuỗi quá khứ ($L = 7$ ngày `[t-6..t]`):** `rainfall_mm`, `level_filtered`, $\sin(\text{month})$, $\cos(\text{month})$, `monsoon_season`.
- **Nhánh ngữ cảnh & tương lai đã biết:** `soil_moisture_percent` (ngày $t$), $\sin/\cos(\text{month}_{t+1})$, `monsoon_next`, và `rainfall_forecast_next` (Kịch bản B).

Ba kiến trúc cài đặt thuần PyTorch trong `ml_dl/models.py`:
1. **`ResidualMLP+Emb` (`resmlp`):** Mạng phần dư dạng bảng (10/11 đặc trưng giống MLlib + Station/Basin Embeddings) kèm nhánh nối tắt tuyến tính (`linear_skip`) giữ khả năng ngoại suy đỉnh lũ cực đoan `> 100 m`.
2. **`BiGRU+Attention` (`bigru`):** Bi-GRU 2 tầng xử lý trực tiếp chuỗi 7 ngày kết hợp Additive Temporal Attention điều kiện hóa theo ngữ cảnh và Embedding trạm.
3. **`TemporalFusionTransformer` (`tft`):** Cài đặt đầy đủ Static Covariate Encoder, Variable Selection Network (VSN), LSTM Encoder, Static Enrichment và Multi-Head Attention viết tường minh (ONNX-safe). Nhánh hồi quy dự báo đồng thời **3 phân vị không cắt nhau `[P10, P50, P90]`** cung cấp dải tin cậy 80%.

---

## 2. Kết quả thực nghiệm trên tầng Silver (Tập Test: 2022–2024)

Cùng mốc chia thời gian **Train (2000–2018: 346.650)** / **Val (2019–2021: 54.800)** / **Test (2022–2024: 54.800)**, `seed = 42`, chọn ngưỡng trên Validation đạt `Recall >= 0,90`.

### 2.1. Kịch bản B — Hồi quy mực nước ngày $t+1$ (Đối chiếu với Spark MLlib)

| Mô hình | Nhiễu mưa $t+1$ | RMSE (m) | MAE (m) | $R^2$ (NSE) | RMSE top 5% (m) | Độ phủ P10–P90 |
|---|---:|---:|---:|---:|---:|---:|
| LinearRegression *(Spark MLlib)* | 0% | 1,5020 | 0,7750 | 0,9340 | **5,6100** | — |
| GBTRegressor *(Spark MLlib)* | 0% | 1,9230 | 0,7210 | 0,8920 | 7,9600 | — |
| **ResidualMLP+Emb *(chọn chạy thật)*** | 0% | **1,4387** | 0,6873 | **0,9394** | 5,6870 | — |
| BiGRU+Attention | 0% | 1,4475 | **0,6866** | 0,9386 | 5,7537 | — |
| TFT (P50 & P10–P90) | 0% | 1,4668 | 0,6872 | 0,9370 | 5,8447 | 78,89% |
| LinearRegression *(Spark MLlib)* | ±20% | 1,6120 | 0,8110 | 0,9240 | **6,0700** | — |
| **ResidualMLP+Emb** | ±20% | **1,5726** | 0,7157 | **0,9276** | 6,3136 | — |
| BiGRU+Attention | ±20% | 1,6238 | 0,7537 | 0,9228 | 6,4767 | — |
| TFT (P50 & P10–P90) | ±20% | 1,5815 | **0,7037** | 0,9267 | 6,3868 | **80,05%** |

### 2.2. Kịch bản B — Phân loại cảnh báo ngập ngày $t+1$

| Mô hình | Nhiễu mưa $t+1$ | Ngưỡng (Val) | TP | FP | FN | Recall (POD) | Precision | CSI | PR-AUC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| RandomForest *(Spark MLlib)* | 0% | 0,9540 | 1.148 | 0 | 143 | 0,8890 | 1,0000 | 0,8890 | 0,9680 |
| ResidualMLP+Emb | 0% | 0,9997 | 1.155 | 0 | 136 | 0,8947 | 1,0000 | 0,8947 | 0,9672 |
| BiGRU+Attention | 0% | 1,0000* | **1.159** | 0 | **132** | **0,8978** | 1,0000 | **0,8978** | 0,9692 |
| **TFT *(chọn chạy thật)*** | 0% | **0,9929** | 1.151 | 0 | 140 | 0,8916 | 1,0000 | 0,8916 | **0,9712** |
| RandomForest *(Spark MLlib)* | ±20% | — | 1.151 | 0 | 140 | 0,8920 | 1,0000 | 0,8920 | 0,9570 |
| ResidualMLP+Emb | ±20% | 0,9999 | 1.145 | 0 | 146 | 0,8869 | 1,0000 | 0,8869 | 0,9550 |
| BiGRU+Attention | ±20% | 0,9975 | 1.145 | 0 | 146 | 0,8869 | 1,0000 | 0,8869 | 0,9552 |
| **TFT** | ±20% | 0,9997 | **1.151** | 0 | **140** | **0,8916** | 1,0000 | **0,8916** | **0,9561** |

*\*Ghi chú kỹ thuật: `BiGRU+Attention` Kịch bản B có ngưỡng tối ưu bị bão hòa `float32` ở mức `1.0`, nên `TFT` (ngưỡng `0,992891`, `PR-AUC` cao nhất) được chọn triển khai thực tế vào tầng Gold để bảo đảm an toàn số học khi suy luận CPU.*

### 2.3. Kịch bản A — Thuần quá khứ (Đối chứng giới hạn dữ liệu)
- Hồi quy: **`BiGRU+Attention`** đạt `RMSE = 5,1659 m`, `R² = 0,2182` (mô hình duy nhất vượt mốc mùa vụ Climatology `0,218` và GBT `0,210`).
- Phân loại: `ResidualMLP+Emb` đạt `PR-AUC = 0,0872`, `BiGRU+Attention` đạt `0,0863` (vượt Random Forest `0,079`). Kết quả xác nhận giới hạn ở Kịch bản A xuất phát từ việc tập dữ liệu tổng hợp thiếu quán tính dòng chảy thực tế.

---

## 3. Cấu hình triển khai mặc định trong Pipeline chính (`streaming/gold.py`)

- **Kịch bản B (Chính — phát cảnh báo):** Hồi quy `ResidualMLP+Emb` (`289 KB`) + Phân loại `TFT` (`1,40 MB`, ngưỡng `0,992891`).
- **Kịch bản A (Đối chứng):** Hồi quy `BiGRU+Attention` (`624 KB`) + Phân loại `BiGRU+Attention` (`626 KB`, ngưỡng `0,730750`).
- Toàn bộ 12 file ONNX đã được kiểm chứng sai số tuyệt đối tối đa `< 5e-6` so với PyTorch GPU và ổn định trên các batch size động `[1, 17, 50, 128]`.

---

## 4. Hướng dẫn chạy & tái lập

### Chạy Pipeline Streaming với tầng Gold ONNX (trong Docker)
```bash
# 1. Build lại image Spark (có onnxruntime) và khởi động cụm
docker compose build spark-master spark-worker
docker compose up -d

# 2. Chạy luồng Bronze + Silver + Gold (mặc định --backend onnx; thêm --backend mllib để dùng Spark MLlib cũ)
docker exec -it -w /opt/app -e PYTHONPATH=/opt/app spark-master \
  /opt/spark/bin/spark-submit \
  --conf spark.sql.shuffle.partitions=10 \
  streaming/pipeline.py --topic sensor-raw --backend onnx
```

### Kiểm chứng nhanh toàn bộ 12 file ONNX trên CPU (không cần PyTorch/Docker)
```bash
python -m ml_dl.onnx_inference --scenario B
python -m ml_dl.onnx_inference --scenario A
```

### Huấn luyện lại từ đầu (trên máy có GPU CUDA)
```bash
python -m ml_dl.prepare_silver
python -m ml_dl.train_dl --source silver --scenario B --forecast-noise 0.0 --export-onnx
python -m ml_dl.train_dl --source silver --scenario B --forecast-noise 0.2
python -m ml_dl.train_dl --source silver --scenario A --export-onnx
python -m ml_dl.plot_dl_reports --source silver --noise 0
```