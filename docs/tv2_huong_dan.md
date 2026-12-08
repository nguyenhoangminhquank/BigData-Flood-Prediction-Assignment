# Phần việc Thành viên 2 — hướng dẫn chạy và tích hợp

## 1. Các file

| File | Nội dung |
|---|---|
| `streaming/tv2_clean_dataset.py` | Giai đoạn 1: đọc CSV (PySpark, schema tay), sửa tọa độ / quốc gia, kiểm tra chất lượng, lưu Parquet + `stations_clean.csv` + bảng thống kê EDA |
| `common/kalman.py` | **Hàm Kalman + bộ phát hiện lỗi** theo CONTRACT mục 7 (batch + streaming) |
| `common/kalman_fit.py` | Ước lượng tham số theo trạm, các biến thể so sánh, hàm chấm điểm |
| `streaming/tv2_kalman_fit.py` | Ước lượng tham số (train 2000–2018) + dò ngưỡng → `common/kalman_params.json` |
| `common/kalman_params.json` | Tham số 50 trạm + ngưỡng bộ phát hiện (đã sinh sẵn, đưa lên Git) |
| `streaming/tv2_kalman_batch.py` | Lọc toàn bộ bằng `applyInPandas` → `data/lake/silver_batch/` + bảng chấm điểm |
| `streaming/tv2_kalman_stream.py` | Mẫu Structured Streaming với `applyInPandasWithState` (nguồn Kafka hoặc file) + kiểm tra trùng khớp với batch |
| `common/spark_utils.py` | Gửi package `common/` cho executor (`addPyFile`), đường dẫn `data/`, `read_noisy()` đọc `data/noisy/v1/*.parquet` của TV1 |
| `notebooks/01_eda.ipynb` | EDA, 6 hình, bằng chứng dữ liệu mô phỏng, kiểm tra triều 14,77 ngày |
| `notebooks/02_kalman_evaluation.ipynb` | Đánh giá Kalman: RMSE trước/sau, so sánh biến thể, độ nhạy Q/R, Precision/Recall |
| `notebooks/figures/` | 12 hình cho báo cáo |
| `docs/tv2_bao_cao_kalman.md` | Nội dung + bảng số liệu cho báo cáo |
| `tests/test_kalman.py` | Kiểm thử nhanh (không cần Spark): `python -m pytest tests -q` |

## 2. Chạy lại từ đầu

Đặt `station_daily_data_full.csv` (bản phân cách `;` của nhóm) vào `data/raw/`, bật hạ tầng (`docker compose up -d`),
rồi chạy lần lượt. Job làm sạch của TV2 đọc được cả bản `,` gốc trong zip, nhưng `common/noise.py` của TV1 chỉ đọc bản `;`.

```powershell
docker exec spark-master python3 /opt/app/common/noise.py                                           # module nhiễu của TV1 -> data/noisy/v1/
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_clean_dataset.py        # ~1 phút
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_fit.py           # ~5 phút (dò 300 tổ hợp)
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_batch.py         # ~1 phút

# streaming: tạo luồng giả lập từ file rồi chạy + so khớp với batch
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_stream.py --prepare --stations 5
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_stream.py --source file --fresh --available-now --verify
```

Thời gian đo trên máy 2 nhân ở chế độ local; cụm Docker (1 worker, 2 nhân) tương đương.
Bước `tv2_kalman_fit.py` có thể bỏ qua: `common/kalman_params.json` đã có sẵn trong repo.

Notebook chạy trên máy (venv của dự án), chỉ đọc kết quả bằng pandas:

```powershell
pip install -r notebooks/requirements.txt
cd notebooks; jupyter lab
```

## 3. Dành cho TV1: nhúng Kalman vào pipeline

**Batch**

```python
from common.kalman import KalmanConfig, make_batch_fn, output_schema
from common.spark_utils import ship_common_package

ship_common_package(spark)                       # gửi common/ cho executor
cfg = KalmanConfig.from_json()                   # đọc /opt/app/common/kalman_params.json
inp = df.select("message_id", "station_id", "event_time", "rainfall_mm", "water_level_m", ...)
silver = inp.groupBy("station_id").applyInPandas(make_batch_fn(cfg), schema=output_schema(inp.schema))
```

**Streaming** (sau khi parse JSON từ `sensor-raw`, `event_time` đã là timestamp)

```python
from common.kalman import STATE_DDL, KalmanConfig, make_stateful_fn, output_schema

out_schema = output_schema(parsed.schema)        # cột đầu vào + 5 cột của bộ lọc
silver = parsed.groupBy("station_id").applyInPandasWithState(
    make_stateful_fn(cfg, out_schema.fieldNames()),
    outputStructType=out_schema, stateStructType=STATE_DDL,
    outputMode="append", timeoutConf="NoTimeout")
```

- Cột thêm vào: `level_filtered`, `innovation`, `innovation_z`, `fault_flag` (theo CONTRACT mục 7) và
  `fault_reason` (chuỗi `spike` / `stuck` / `drift` / `dropout`, có thể ghép bằng dấu phẩy; rỗng khi bình thường).
  Bảng `sensor_readings` chưa có `innovation_z`, `fault_reason`: bỏ đi khi ghi, hoặc thêm cột nếu muốn hiện trên dashboard.
- Map sang bảng `sensor_readings`: `level_raw` = `water_level_m`.
- Trạng thái của từng trạm nằm trong checkpoint của job; dừng / chạy lại vẫn lọc tiếp đúng chỗ.
  Bản tin có `event_time` ≤ ngày cuối đã xử lý (Kafka phát lại) bị bỏ qua.
- Job phải đặt `spark.sql.session.timeZone = UTC` (đã có trong `spark-defaults.conf` của image). Hàm dùng tháng của
  `event_time` để lấy hệ số mùa vụ.
- Bộ lọc giả định mỗi trạm có một bản tin mỗi ngày (ngày mất gói gửi `water_level_m = null`, đúng CONTRACT mục 3).

**Đọc file nhiễu bằng Spark:** `readings.parquet` / `ground_truth.parquet` do pandas ghi nên `event_time` ở độ chính xác
nano giây, Spark 3.5 không đọc được trực tiếp. Dùng `common.spark_utils.read_noisy(spark, "readings")`, hoặc sửa
`common/noise.py` ghi bằng `to_parquet(..., coerce_timestamps="us", allow_truncated_timestamps=True)`.

## 4. Dành cho TV3

- `data/lake/silver_batch/` có `level_filtered` cho toàn bộ 2000–2024 (lọc từ noise v1), nối theo `message_id`
  (`<station_id>_<YYYY-MM-DD>`) hoặc (`station_id`, `event_time`) → dùng cho thí nghiệm "mô hình trên dữ liệu nhiễu
  vs đã lọc" của Giai đoạn 4.
- `ml/config.py` hiện đọc `data/noisy/` và `data/lake/silver/`. Để chạy thí nghiệm theo lô cần đổi thành
  `data/noisy/v1/readings.parquet` (cột `water_level_m`) hoặc `ground_truth.parquet` (cột `level_noisy`), và
  `data/lake/silver_batch/`. `data/lake/silver/` để dành cho pipeline streaming của TV1.
- `data/lake/clean/station_daily/` là dữ liệu sạch (giá trị thật) cho các đặc trưng khác.
- Lưu ý từ EDA: nhãn ngập gần như là ngưỡng của lượng mưa cùng ngày (mưa > 60 mm → 100% ngập), nên kịch bản B
  sẽ có điểm rất cao; `monsoon_season` chỉ là tháng 6–10.
