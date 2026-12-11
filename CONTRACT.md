# Hợp đồng giao diện (Interface Contract)

Dự án: **Dự báo mực nước và nguy cơ ngập lụt từ dữ liệu cảm biến IoT**
Phiên bản: **v0.11**

Tài liệu này quy định dữ liệu trao đổi giữa các thành phần của hệ thống và giữa các thành viên. Mọi thay đổi phải được cập nhật vào đây và thông báo cho cả nhóm **trước khi** sửa code.

Trạng thái mỗi mục:

- ✅ **ĐÃ CHỐT**: viết code theo đúng mục này.
- ⏳ **CHƯA CHỐT**: dùng tạm giá trị ghi ở đây, sẽ thay đổi; người quyết định ghi rõ ở mục 10.

---

## 1. Quy ước chung ✅

| Quy ước | Nội dung |
|---|---|
| Thời gian | Theo **UTC**, chuẩn **ISO 8601**: `2022-08-15T00:00:00Z`; có mili giây khi cần: `2026-11-17T04:10:05.123Z`. Trong PostgreSQL dùng kiểu `TIMESTAMPTZ`, múi giờ máy chủ `UTC` |
| Tên cột / trường | Theo định dạng `snake_case`, đơn vị đặt ở cuối: `_mm`, `_m`, `_percent`, `_ms`. **Không** đặt tên trùng từ khóa SQL (`offset`, `partition`, `timestamp`, `key`…); cột lấy từ metadata Kafka thêm tiền tố `kafka_` (`kafka_key`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`) |
| Giá trị thiếu | Luôn là `null`. **Không** dùng `-999`, `NaN`, chuỗi rỗng hay giá trị giả khác |
| Số thực | `double` (PostgreSQL: `DOUBLE PRECISION`), dấu chấm thập phân (`41.2`) |
| Mã trạm | Giữ nguyên `station_id` của dữ liệu gốc, ví dụ `ASIA_0009` |
| Seed ngẫu nhiên | **`42`** cho mọi bước sinh dữ liệu ngẫu nhiên |
| Mã hóa văn bản | UTF-8 |

---

## 2. Môi trường và điểm kết nối ✅

Toàn bộ hạ tầng khởi chạy bằng `docker compose up -d` từ thư mục gốc dự án. Mật khẩu và tham số máy cục bộ đặt trong `.env` (không đưa lên Git); danh sách biến cần khai báo xem trong `.env.example`.

### 2.1. Phiên bản

| Thành phần | Phiên bản |
|---|---|
| Kafka (chế độ KRaft, 1 broker) | `apache/kafka:3.9.0` |
| Kafka UI | `provectuslabs/kafka-ui:v0.7.2` |
| PostgreSQL | `postgres:16` |
| Python (môi trường ảo của dự án) | **3.11** (PySpark 3.5 chưa hỗ trợ Python mới hơn) |
| Thư viện Python trong venv (`requirements.txt`) | `confluent-kafka` (Producer), `pandas==2.2.3`, `pyarrow==17.0.0` (đọc Parquet, cùng phiên bản với image Spark), `jsonschema==4.23.0` (kiểm tra bản tin) |
| Spark (standalone: 1 master + 1 worker) | Image riêng `floodprediction/spark:3.5.3`, build từ `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` (`infra/spark/Dockerfile`) |
| Python **bên trong** image Spark | 3.10 |
| Thư viện Python trong image Spark | `numpy==1.26.4`, `pandas==2.2.3`, `pyarrow==17.0.0`, `psycopg2-binary==2.9.9`, `pyyaml==6.0.2` |
| Connector của Spark (tải qua `spark.jars.packages`) | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`, `org.postgresql:postgresql:42.7.4` |
| Grafana | `grafana/grafana:11.3.0` |

### 2.2. Địa chỉ kết nối

Chương trình **trong** mạng Docker (Spark, Grafana…) và chương trình **trên máy** (Producer, notebook…) dùng địa chỉ khác nhau:

| Dịch vụ | Từ trong Docker | Từ máy (Windows) |
|---|---|---|
| Kafka | `kafka:9092` (listener INTERNAL) | `localhost:9094` (listener EXTERNAL) |
| PostgreSQL | `postgres:5432` | `localhost:${POSTGRES_HOST_PORT}` (mặc định `5433`) |
| Kafka UI | — | http://localhost:8085 |
| Spark master | `spark://spark-master:7077` | Giao diện cụm: http://localhost:8080 |
| Spark worker | — | Giao diện worker: http://localhost:8081 |
| Ứng dụng Spark đang chạy (driver) | — | http://localhost:4040 (chỉ có khi đang có job; có tab Structured Streaming) |
| Grafana | `grafana:3000` | http://localhost:3000 |

### 2.3. Biến môi trường (`.env`)

| Biến | Ý nghĩa |
|---|---|
| `KAFKA_CLUSTER_ID` | Mã định danh cụm Kafka (sinh bằng `kafka-storage.sh random-uuid`) |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Tài khoản và tên database |
| `POSTGRES_HOST_PORT` | Cổng PostgreSQL mở ra máy; đổi nếu cổng mặc định đã bị chiếm |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | Tài khoản đăng nhập giao diện Grafana (chỉ có hiệu lực ở lần khởi động đầu của volume `grafana_data`) |
| `GRAFANA_DB_PASSWORD` | Mật khẩu user chỉ đọc `grafana_reader`; chỉ truyền vào container `postgres` và `grafana` |

Các biến `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` cũng được truyền vào container `spark-master` để job Spark đọc bằng `os.environ[...]`; container Spark **không** nhận `GRAFANA_DB_PASSWORD` (quyền tối thiểu). **Không viết mật khẩu trong code.**

### 2.4. Quy tắc chạy job Spark ✅

- **Mọi job Spark chạy bên trong container**, gửi từ `spark-master`:
  `docker exec [-it] spark-master /opt/spark/bin/spark-submit /opt/app/<thư-mục>/<file>.py`
  Không chạy PySpark từ Python trên Windows: driver và executor phải dùng **cùng phiên bản Python** (3.10 trong image).
- Dùng `-it` khi script cần nhập từ bàn phím (`input()`) hoặc khi cần dừng job streaming bằng `Ctrl+C`.
- **Đường dẫn trong job là đường dẫn bên trong container:**

| Trên máy | Trong container Spark (master và worker) |
|---|---|
| `./streaming` | `/opt/app/streaming` |
| `./common` | `/opt/app/common` |
| `./data` | `/opt/app/data` |
| `./ml` | `/opt/app/ml` |

- **Cấu hình mặc định** đặt trong `infra/spark/spark-defaults.conf` (nằm trong image; sửa xong phải `docker compose build`):

| Cấu hình | Giá trị |
|---|---|
| `spark.master` | `spark://spark-master:7077` (không cần gõ `--master`) |
| `spark.jars.packages` | Hai connector ở mục 2.1 |
| `spark.jars.ivy` | `/tmp/.ivy2` (volume `spark_ivy`, lưu đệm thư viện đã tải) |
| `spark.sql.session.timeZone` | `UTC` |
| `spark.cores.max` | Không đặt: mỗi ứng dụng dùng toàn bộ 2 nhân của worker. **Tại một thời điểm chỉ chạy một ứng dụng trên cụm**; khi cần chạy song song thì ghi đè `--conf spark.cores.max=1` cho từng job |

- Mỗi job gọi `spark.sparkContext.setLogLevel("WARN")` sau khi tạo SparkSession.
- **Chạy module `ml/` trên cụm:** chạy từ thư mục gốc dự án trong container để Python tìm thấy package `ml`:
  `docker exec -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit ml/<file>.py`
- **Ngoại lệ, huấn luyện mô hình (TV3):** chạy **offline** bằng PySpark chế độ local trên máy cá nhân Linux/WSL (`pyspark==3.5.3`, RAM ≥ 4 GB), vì cụm dùng chung không đủ RAM cho Random Forest/GBT. Kết quả duy nhất đưa vào dự án là thư mục `ml/artifacts/` (mục 7.1). Dự báo trong luồng vẫn chạy trên cụm.
- **SparkSession:** chỉ script chạy độc lập (job streaming, script huấn luyện/đánh giá) mới tạo SparkSession. Module thư viện (`ml/inference.py`, hàm dùng chung) **không** tự tạo session. Cấu hình `master`, `spark.driver.memory`, `spark.sql.*` chỉ được đặt trong code khi chạy local (không qua `spark-submit`); khi chạy trên cụm, cấu hình lấy từ `spark-defaults.conf`, cộng `--conf` truyền lúc `spark-submit` nếu job cần (ví dụ `spark.sql.shuffle.partitions` của pipeline, bên dưới).
- **Job streaming:** mỗi job có thư mục checkpoint riêng `data/lake/_checkpoints/<tên-job>/`. Offset đã đọc từ Kafka lưu trong checkpoint, không lưu ở consumer group. Xóa checkpoint làm job đọc lại từ đầu topic và **ghi trùng** nếu đích không ghi idempotent: chỉ xóa khi chủ động muốn xử lý lại.
- **Một checkpoint chỉ cho một job đang chạy:** hai job cùng checkpoint thì Spark báo `Multiple streaming queries are concurrently using ...` và dừng. Dừng job streaming bằng `Ctrl+C`, kiểm tra http://localhost:8080 không còn ứng dụng trước khi chạy lại.
- **Sau `docker compose down`** (Kafka mất toàn bộ bản tin, topic tạo lại từ offset 0): **phải xóa checkpoint** của các job đọc Kafka. Nếu không, job tiếp tục từ offset cũ và **bỏ qua** bản tin mới; tùy chọn `failOnDataLoss=false` chỉ giúp job không dừng, không giúp đọc lại từ đầu. Checkpoint `silver_<topic>` đọc file Bronze, không đọc Kafka, nên **giữ nguyên**.
- **Pipeline streaming chạy trong một ứng dụng** `streaming/pipeline.py` *(v0.8, v0.9)*: hai truy vấn streaming (Bronze, Silver), mỗi truy vấn một checkpoint riêng; tầng Gold chạy bên trong lô của Silver (mục 3.6):
  `docker exec -it -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit --conf spark.sql.shuffle.partitions=10 streaming/pipeline.py [--topic sandbox] [--alert-topic <topic>] [--no-gold] [--trigger "20 seconds"]`
  Một ứng dụng = một driver: tiết kiệm RAM của `spark-master` và đúng quy tắc một ứng dụng trên cụm. `-w /opt/app -e PYTHONPATH=/opt/app` để Python tìm thấy package `streaming`, `common`.
- **`spark.sql.shuffle.partitions = 10` bắt buộc với pipeline:** truy vấn có trạng thái (Silver) ghi số partition của kho trạng thái vào checkpoint ở lần chạy đầu và không đổi được sau đó (mặc định 200, tức 200 kho trạng thái cho 50 trạm). `pipeline.py` kiểm tra giá trị này khi khởi động; muốn đổi phải xóa checkpoint Silver.

---

## 3. Bản tin cảm biến: topic `sensor-raw` ✅

Mỗi bản tin là **một lần đo trong một ngày của một trạm**, định dạng JSON.

| Trường | Kiểu | Null? | Ý nghĩa | Trạng thái |
|---|---|---|---|---|
| `message_id` | string | Không | Định danh duy nhất: `<station_id>_<YYYY-MM-DD>`. Dùng để loại trùng và đối soát | ✅ |
| `schema_version` | int | Không | Phiên bản schema, hiện tại `1` | ✅ |
| `station_id` | string | Không | Mã trạm; đồng thời là **key** của bản tin Kafka | ✅ |
| `event_time` | string (ISO 8601, UTC) | Không | **Thời điểm đo** (ngày trong dữ liệu). Dùng cho xử lý theo thời gian và watermark | ✅ |
| `sent_at` | string (ISO 8601, UTC, ms) | Không | **Thời điểm Producer gửi** (giờ thật). Dùng để đo độ trễ đầu–cuối | ✅ |
| `rainfall_mm` | double | Không | Lượng mưa ngày t. **Không gắn nhiễu** | ✅ |
| `rainfall_forecast_next` | double | Có | Lượng mưa "dự báo" ngày t+1 (phục vụ kịch bản B). Là **đầu vào** giả lập bản tin dự báo thời tiết từ nguồn bên ngoài, **không** phải đầu ra của mô hình. Trong noise v1 bằng **lượng mưa thật ngày t+1** (dự báo hoàn hảo, cận trên của kịch bản B). Null ở ngày cuối của chuỗi | ✅ |
| `soil_moisture_percent` | double | Không | Độ ẩm đất (đặc trưng cho mô hình) | ✅ |
| `monsoon_season` | int (0/1) | Không | Mùa gió; trong dữ liệu gốc bằng 1 đúng khi tháng ∈ [6, 10] ở mọi trạm. Gửi kèm bản tin; nếu thiếu, `ml/inference.py` tự suy ra từ tháng | ✅ |
| `water_level_m` | double | **Có** | Mực nước **đã gắn nhiễu / lỗi**. Null khi mất gói | ✅ |

**Không có trong bản tin**:

- Nhãn lỗi cảm biến (`fault_type`): chỉ nằm trong file ground truth (mục 5), để bộ phát hiện lỗi không "nhìn thấy đáp án".
- Thông tin tĩnh của trạm (tên, lưu vực, quốc gia, tọa độ): lấy từ bảng `stations` khi cần (join).
- `flood_risk_score`, `severity_level`: rò rỉ nhãn, không dùng ở bất kỳ đâu trong pipeline.

**Ví dụ bản tin:**

```json
{
  "message_id": "ASIA_0009_2022-08-15",
  "schema_version": 1,
  "station_id": "ASIA_0009",
  "event_time": "2022-08-15T00:00:00Z",
  "sent_at": "2026-11-17T04:10:05.123Z",
  "rainfall_mm": 41.2,
  "rainfall_forecast_next": 37.9,
  "soil_moisture_percent": 63.5,
  "monsoon_season": 1,
  "water_level_m": null
}
```

### 3.1. Kiểm tra schema ✅ (Producer và Spark)

Kafka không tự kiểm tra nội dung bản tin, nên schema được thực thi ở hai đầu:

- **Schema máy đọc được:** `common/schemas/sensor_raw.v1.json` (chuẩn JSON Schema), là nguồn sự thật duy nhất cho mục 3.
- **Producer** ✅ kiểm tra từng bản tin với schema (JSON Schema draft 2020-12, `jsonschema`) trước khi gửi; bản tin sai **không được gửi**, Producer in `[SAI SCHEMA]` và đếm số bản tin sai.
- Schema quy định: đủ 10 trường (trường null được vẫn phải có mặt, mang giá trị `null`); không có trường lạ; chỉ `water_level_m` và `rainfall_forecast_next` được null; định dạng `station_id`, `message_id`, thời gian ISO 8601 UTC; `rainfall_mm`, `water_level_m` ≥ 0; `soil_moisture_percent` ∈ [0, 100]; `monsoon_season` ∈ {0, 1}; `schema_version` = 1.
- **Spark (tầng Bronze, mục 3.3)** ✅ parse theo schema; bản tin không parse được hoặc vi phạm quy tắc được đưa vào vùng **cách ly** (dead-letter) kèm lý do, không làm dừng pipeline. Kiểm tra ở Spark là bắt buộc dù Producer đã kiểm tra: Kafka nhận mọi byte, nên bản tin có thể đến từ nguồn khác hoặc bị gửi nhầm (phòng thủ nhiều lớp).
- Schema Registry (kiểm tra ngay tại Kafka) đưa vào hướng phát triển.

### 3.2. Producer ✅ (TV1, `producer/producer.py`)

| Quy định | Nội dung |
|---|---|
| Nguồn | `data/noisy/<version>/readings.parquet` (mục 5.1) |
| Chạy ở đâu | Trên máy, trong venv; kết nối `localhost:9094`. Producer đóng vai thiết bị IoT bên ngoài cụm xử lý |
| Đích | Topic `sensor-raw` (thử nghiệm: `--topic sandbox`), key = `station_id` |
| Khoảng phát mặc định | **25/12/2021 → 31/12/2024**: tập test 2022–2024 cộng 7 ngày làm nóng để tầng Gold có đủ lịch sử 7 ngày từ 01/01/2022. Train/validation do TV2, TV3 xử lý theo lô trực tiếp từ Parquet |
| Nhịp phát | Mỗi "ngày giả lập" gửi 50 bản tin (1 bản tin/trạm), rồi chờ theo `--days-per-sec` (mặc định 1 ngày/giây) |
| `sent_at` | Gắn lúc gửi (giờ thật, UTC, mili giây) |
| Độ tin cậy | `acks=all` (broker ghi xong mới tính là thành công), `enable.idempotence=true` (gửi lại khi lỗi mạng không tạo bản tin trùng trong Kafka); kết thúc bằng `flush()` |
| Chạy lại | Mỗi lần chạy lại Producer, bản tin được gửi thêm một lần (offset mới). Phía database chống trùng nhờ khóa chính (mục 8.4) |

### 3.3. Tầng Bronze ✅ (TV1, `streaming/bronze.py`)

| Quy định | Nội dung |
|---|---|
| Nguồn | Topic `sensor-raw` (thử nghiệm: `--topic sandbox`), đọc từ `kafka:9092`, `startingOffsets=earliest` (chỉ có tác dụng lần đầu) |
| Micro-batch | Trigger 10 giây; tối đa 10.000 bản tin/lô (`maxOffsetsPerTrigger`); `failOnDataLoss=false` |
| Bản tin hợp lệ | Parse được và: đủ `message_id`, `schema_version`, `station_id`, `event_time`, `sent_at`, `rainfall_mm`, `soil_moisture_percent`, `monsoon_season`; `schema_version` = 1; `event_time` dạng `yyyy-MM-ddTHH:mm:ssZ`, `sent_at` dạng `yyyy-MM-ddTHH:mm:ss.SSSZ`; `rainfall_mm`, `water_level_m` ≥ 0; `monsoon_season` ∈ {0, 1}; **key Kafka = `station_id`** |
| Ghi | `foreachBatch`: hợp lệ → `data/lake/bronze/`, vi phạm → `data/lake/bronze_deadletter/`; Parquet, **phân vùng theo `ingest_date`** (ngày Spark nhận bản tin); mỗi lô gộp thành **1 file** (`coalesce(1)`) để tầng Silver liệt kê ít file |
| Không sửa dữ liệu | Bronze giữ nguyên giá trị đã nhận (chỉ đổi chuỗi thời gian thành timestamp); **không loại trùng**: bản tin gửi lại hoặc lô xử lý lại sau sự cố đều được ghi, Silver loại trùng |
| Chỉ số | Mỗi lô ghi 1 dòng `pipeline_metrics` với `stage = 'bronze'` (mục 8.1) |
| Checkpoint | `data/lake/_checkpoints/bronze_<topic>/` |
| Chạy | Trong `streaming/pipeline.py` cùng Silver (mục 2.4); chạy riêng: `streaming/bronze.py` (hàm `start_bronze`) |

**Cột của `bronze/`:** `message_id`, `schema_version`, `station_id`, `event_time` (timestamp), `sent_at` (timestamp), `rainfall_mm`, `rainfall_forecast_next`, `soil_moisture_percent`, `monsoon_season`, `water_level_m`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingested_at` (thời điểm Spark xử lý), `ingest_date` (cột phân vùng). Schema này được khai báo trong hằng số `BRONZE_DDL` (`streaming/bronze.py`); tầng Silver dùng nó để đọc luồng. **Đổi cột Bronze thì sửa `BRONZE_DDL` cùng lúc.**

**Cột của `bronze_deadletter/`:** `kafka_key`, `raw_value` (chuỗi gốc, giữ nguyên), `error_reason` (các lý do, ngăn cách bằng `; `, ví dụ `thieu sent_at; rainfall_mm am`), `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingested_at`, `ingest_date`.

**Vì sao phân vùng theo `ingest_date`** (không theo `basin`, `station_id` hay ngày đo): bản tin không có `basin`; Bronze là nhật ký "đã nhận gì, khi nào", nên được đọc lại theo khoảng thời gian nhận (xử lý lại, kiểm tra, xóa dữ liệu cũ); mỗi lô chỉ ghi vào một thư mục (ngày hiện tại) nên ít file nhỏ. Silver và Gold phân vùng theo `basin` để phục vụ truy vấn phân tích.

### 3.4. Các tầng dữ liệu Bronze, Silver, Gold ✅

**Luồng xử lý của tầng Bronze** (nguồn là bản tin do `producer/producer.py` gửi):

1. `producer.py` đọc `data/noisy/v1/readings.parquet`, mỗi "ngày giả lập" gửi 50 bản tin JSON (1 bản tin/trạm, key = `station_id`) vào topic `sensor-raw`.
2. Job Bronze đọc topic liên tục; cứ **10 giây** gom các bản tin mới thành một **micro-batch** (tối đa 10.000 bản tin).
3. Với mỗi micro-batch: chuyển chuỗi JSON thành các cột theo schema, đổi chuỗi thời gian thành timestamp, kiểm tra từng bản tin theo quy tắc ở mục 3.3.
4. Bản tin **hợp lệ** ghi vào `data/lake/bronze/` kèm thông tin nguồn (`kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingested_at`); bản tin **lỗi** ghi vào `data/lake/bronze_deadletter/` với chuỗi gốc và lý do. Cả hai là Parquet, phân vùng theo `ingest_date`.
5. Ghi 1 dòng chỉ số (số bản tin, thông lượng, độ trễ `ingested_at − sent_at`) vào bảng `pipeline_metrics`.
6. Lưu offset đã xử lý vào checkpoint `data/lake/_checkpoints/bronze_<topic>/`: khởi động lại thì đọc tiếp, không đọc lại từ đầu.

Bronze **không sửa giá trị và không loại trùng**: giữ đúng những gì đã nhận.

**So sánh ba tầng:**

| | **Bronze** | **Silver** | **Gold** |
|---|---|---|---|
| Câu hỏi trả lời | Hệ thống đã nhận được gì, khi nào? | Mực nước thật lúc này là bao nhiêu? Cảm biến nào đang hỏng? | Ngày mai mực nước bao nhiêu, có ngập không, có cần cảnh báo không? |
| Dữ liệu | Bản tin cảm biến nguyên trạng (đã parse), kể cả bản trùng; bản tin lỗi tách riêng | Mỗi trạm mỗi ngày đúng 1 dòng: `level_raw`, `level_filtered`, `innovation`, `fault_flag`, `fault_reason` | Dự báo mực nước và xác suất ngập ngày t+1 (kịch bản A, B); cảnh báo (kịch bản B, vượt ngưỡng) |
| Xử lý | Parse, kiểm tra schema, tách dead-letter | Kalman filter theo từng trạm (hàm mục 7), giữ trạng thái giữa các lô; loại trùng theo (`station_id`, `event_time`) (mục 3.5) | Lấy 6 ngày lịch sử từ `sensor_readings`, tính đặc trưng, chạy mô hình (module `ml/`, mục 7.1), so ngưỡng (mục 3.6) |
| Lưu ở đâu | `data/lake/bronze/`, `bronze_deadletter/` (partition `ingest_date`) | `data/lake/silver/` (partition `basin`), bảng `sensor_readings` | `data/lake/gold/predictions/` (partition `basin`), `gold/alerts/`, bảng `predictions`, `flood_alerts`, topic `flood-alerts` |
| Ý nghĩa nghiệp vụ | **Sổ nhật ký tiếp nhận**: bằng chứng dữ liệu đã đến; tra cứu thiết bị gửi sai; **tính lại** Silver/Gold khi đổi thuật toán mà không cần cảm biến gửi lại. Kafka không lưu lâu dài, Bronze giữ dữ liệu gốc | **Số liệu đáng tin**: mực nước đã loại nhiễu, lấp chỗ mất gói, đánh dấu cảm biến hỏng để giám sát và bảo trì; đầu vào chuẩn cho dự báo, dashboard và đánh giá Kalman | **Thông tin ra quyết định**: dự báo và cảnh báo sớm cho đơn vị phòng chống lũ; dashboard; dữ liệu để đánh giá mô hình và huấn luyện lại |
| Người dùng | TV1 (vận hành, kiểm tra), xử lý lại | TV2 (đánh giá Kalman, dashboard), TV3 (huấn luyện lại), tầng Gold | Người vận hành, hệ thống nhận cảnh báo, dashboard (TV2) |
| Trạng thái | ✅ Bước 8a | ✅ Bước 8b | ✅ Bước 8c |
| Kết quả chạy toàn bộ | 55.150 bản tin (mục 3.7) | 55.150 dòng; RMSE 1,835 → 0,422 m (mục 3.7) | 109.650 dự báo, 1.139 cảnh báo; Precision 1,000, Recall 0,882 (mục 3.7) |

**Nguyên tắc chung:** mỗi tầng chỉ dựa vào tầng ngay trước; mỗi tầng tính lại được từ tầng trước khi logic thay đổi; ghi vào PostgreSQL luôn idempotent (mục 8.4); ground truth (mục 5) nằm ngoài luồng xử lý, chỉ dùng để chấm điểm.

### 3.5. Tầng Silver ✅ (TV1 + hàm Kalman của TV2, `streaming/silver.py`)

| Quy định | Nội dung |
|---|---|
| Nguồn | Parquet `data/lake/bronze/` (thử nghiệm: `data/lake/_<topic>/bronze/`), đọc **theo luồng** (`readStream.parquet`): mỗi chu kỳ chỉ lấy file Bronze mới, danh sách file đã đọc lưu trong checkpoint. Không đọc lại Kafka, không parse và kiểm tra lại. Schema khai báo sẵn (`BRONZE_DDL`, mục 3.3) để chạy được khi Bronze còn rỗng |
| Micro-batch | Trigger 10 giây (thử nghiệm: `--available-now` xử lý hết dữ liệu Bronze đang có rồi dừng) |
| Kalman | `groupBy("station_id").applyInPandasWithState(make_stateful_fn(...))` (mục 7). Trạng thái bộ lọc của 50 trạm nằm trong checkpoint: dừng/chạy lại vẫn lọc tiếp đúng chỗ |
| Loại trùng | Ba lớp: ① hàm Kalman bỏ bản tin có `event_time` ≤ ngày cuối đã xử lý của trạm (bản tin phát lại đến ở lô sau); ② bỏ bản trùng (`station_id`, `event_time`) trong cùng lô; ③ khóa chính `sensor_readings` + `ON CONFLICT DO NOTHING` |
| Gắn lưu vực | Join (broadcast) với bảng `stations` để lấy `basin`; bảng phải có đủ 50 trạm trước khi chạy (mục 8.4) |
| Ghi | `foreachBatch`: (1) Parquet `data/lake/silver/`, phân vùng theo `basin`; (2) bảng `sensor_readings` bằng `psycopg2` (`execute_values`, mỗi partition một kết nối, chạy trên executor), `INSERT ... ON CONFLICT (station_id, event_time) DO NOTHING`; (3) 1 dòng `pipeline_metrics` với `stage = 'silver'`; (4) gọi tầng Gold với chính lô vừa lọc (mục 3.6) |
| Checkpoint | `data/lake/_checkpoints/silver_<topic>/` (file Bronze đã đọc + trạng thái Kalman). Xóa checkpoint thì Silver đọc lại toàn bộ Bronze và Kalman bắt đầu lại từ trạng thái ban đầu |
| Cấu hình | `spark.sql.shuffle.partitions = 10` (mục 2.4); `spark.sql.session.timeZone = UTC` (hàm Kalman lấy tháng theo UTC) |
| Chạy | Trong `streaming/pipeline.py` cùng Bronze; chạy riêng: `streaming/silver.py` (hàm `start_silver`) |

**Cột của `silver/`:** `message_id`, `station_id`, `event_time`, `sent_at`, `rainfall_mm`, `rainfall_forecast_next`, `soil_moisture_percent`, `monsoon_season`, `water_level_m` (số đo thô), `level_filtered`, `innovation`, `innovation_z`, `fault_flag`, `fault_reason`, `basin` (cột phân vùng). Giữ đủ cột của bản tin để tầng Gold dùng lại.

**Ánh xạ sang `sensor_readings`:** `level_raw` = `water_level_m`; `fault_reason` rỗng → `NULL`; không lưu `innovation_z` và các cột chỉ dùng cho dự báo (`soil_moisture_percent`, `rainfall_forecast_next`, `monsoon_season`); `ingested_at` do database điền.

**Kết quả kiểm thử trên `sandbox`** (Producer 1 ngày/giây, 97 ngày × 50 trạm): đủ 4.850 dòng, `level_filtered` không null; phát lại 10 ngày (500 bản tin) thì Bronze ghi thêm, Silver bỏ qua toàn bộ, `sensor_readings` không đổi. Độ trễ trung bình tính từ `sent_at`: Bronze ~5,8 s, Silver ~22,7 s (Producer → PostgreSQL).

### 3.6. Tầng Gold ✅ (TV1 + module `ml/` của TV3, `streaming/gold.py`)

| Quy định | Nội dung |
|---|---|
| Vị trí | **Không** phải truy vấn streaming riêng: hàm `run(silver_df, batch_id)` (tạo bằng `make_gold_step`) được gọi trong `foreachBatch` của Silver, sau khi Silver ghi xong `sensor_readings`. Không có checkpoint hay trạng thái riêng (lịch sử nằm trong PostgreSQL), không chờ thêm một chu kỳ, không liệt kê thêm thư mục `silver/` |
| Mô hình | `FloodPredictor(scenarios=("A", "B"))` nạp **một lần** khi khởi động pipeline (4 `PipelineModel` + ngưỡng trong `thresholds.yaml`); lỗi nạp mô hình làm pipeline dừng ngay từ đầu |
| Lịch sử | JDBC từ `sensor_readings`: `event_time` từ (ngày sớm nhất của lô − 6 ngày) tới ngày muộn nhất của lô (dùng chỉ mục `idx_readings_event_time`), bỏ các dòng thuộc chính lô (`left_anti`), cột `station_id`, `event_time`, `rainfall_mm`, `level_filtered`. Đủ cho mọi đặc trưng cần lịch sử (`rain_lag_1/2`, `rain_sum_3d/7d`, `level_lag_1`); độ ẩm đất, dự báo mưa, mùa chỉ dùng ở ngày hiện tại nên lấy từ lô mới |
| Điều kiện dự báo | Chỉ dòng **mới**, có đúng 6 dòng liền trước **và** dòng xa nhất cách đúng 6 ngày (đặc trưng của `ml/` đếm cửa sổ theo số dòng, thiếu một ngày sẽ tính sai). Kịch bản B bỏ dòng thiếu `rainfall_forecast_next` (ngày cuối chuỗi). 6 ngày đầu sau khi Producer bắt đầu không có dự báo |
| Dự báo | `predictions` (A và B), `event_time` = ngày được dự báo (t+1); Parquet `gold/predictions/`, phân vùng theo `basin` |
| Cảnh báo | **Chỉ kịch bản B** và `flood_prob` ≥ ngưỡng B: bảng `flood_alerts`, Parquet `gold/alerts/` (không phân vùng, ít dòng), topic cảnh báo (key = `station_id`, mục 4.1). `predict()` của `ml/` mặc định chỉ trả cảnh báo B (mục 7.1); Gold vẫn tự tạo cảnh báo B từ bảng dự báo đã cache để không chạy lại mô hình |
| Topic cảnh báo | `--alert-topic`; mặc định `flood-alerts` khi `--topic sensor-raw`, `sandbox` khi chạy thử (không gửi dữ liệu thử vào `flood-alerts`, mục 4) |
| Chỉ số | 1 dòng `pipeline_metrics` với `stage = 'gold'`: `records` = số dòng dự báo (A + B); `latency_ms` tính từ `sent_at` tới lúc Gold ghi xong |
| Idempotent | Ghi PostgreSQL bằng `ON CONFLICT DO NOTHING`; Gold chỉ chạy khi Silver có dòng mới, nên bản tin phát lại không sinh dự báo hay cảnh báo mới |
| Chạy | Trong `streaming/pipeline.py` (mặc định bật; `--no-gold` để chỉ chạy Bronze + Silver) |

**Cột của `gold/predictions/`:** `station_id`, `event_time` (t+1), `scenario`, `level_pred`, `flood_prob`, `basin` (cột phân vùng). **Cột của `gold/alerts/`:** `station_id`, `event_time`, `scenario` (luôn `B`), `flood_prob`, `threshold`.

**Kết quả kiểm thử trên `sandbox`** (Producer 01/07 → 15/08/2022, 46 ngày, 1 ngày/giây): `sensor_readings` 2.300 dòng; `predictions` A 2.000 + B 2.000 (`event_time` 08/07 → 16/08); `flood_alerts` 186 dòng, chỉ kịch bản B (9,3% số dự báo B, sát tỷ lệ ngày ngập tháng 7–8 ~8%); phát lại 5 ngày: không thêm dòng nào ở Silver và Gold. Độ trễ trung bình tính từ `sent_at`: Bronze ~6 s, Silver ~26 s, Gold ~40 s. Một lô Silver + Gold mất ~20 s, dài hơn trigger 10 s: Spark tự gộp dữ liệu tồn thành lô lớn hơn (cảnh báo `falling behind`), không mất dữ liệu.

**Lưu ý khi thử trên `sandbox`:** Gold gửi cảnh báo vào chính topic `sandbox` mà Bronze đang đọc; cảnh báo không đúng schema bản tin cảm biến nên vào dead-letter. Số dead-letter tăng thêm đúng bằng số cảnh báo (186). Khi chạy thật, cảnh báo đi vào `flood-alerts`, Bronze không đọc topic này.

### 3.7. Kết quả chạy toàn bộ và đánh giá ✅ *(v0.11)*

**Cấu hình lần chạy** (10/12/2026, TV1): `streaming/pipeline.py` trên `sensor-raw`, bắt đầu từ trạng thái sạch (đã xóa checkpoint, bảng kết quả, topic); Producer phát 25/12/2021 → 31/12/2024, 1 ngày/giây (50 bản tin/s), một lần, không gián đoạn. Mô hình: `ml/artifacts/` hiện tại (TV3), ngưỡng trong `thresholds.yaml`. Cách chạy và lệnh kiểm tra: README mục 7.6, bước B, D, E. Bản sao lưu dữ liệu 4 bảng kết quả (`pg_dump --data-only`) giữ ở máy TV1, không đưa lên Git.

**Đối soát số dòng:**

| Kiểm tra | Kết quả | Giải thích |
|---|---|---|
| `sensor_readings` | **55.150** dòng, 25/12/2021 → 31/12/2024; `level_filtered` null: 0 | 50 trạm × 1.103 ngày, mỗi trạm mỗi ngày đúng 1 dòng; ngày mất số liệu được Kalman điền giá trị |
| `fault_flag = 1` | **4.122** dòng (7,5%) | Bằng tỷ lệ gắn cờ 0,075 của Kalman dạng batch (TV2) |
| `predictions` | A **54.850** (01/01/2022 → 01/01/2025); B **54.800** (01/01/2022 → 31/12/2024) | 6 ngày đầu (25–30/12/2021) chưa đủ lịch sử nên không dự báo; dự báo đầu tiên làm từ ngày 31/12/2021 cho ngày 01/01/2022 (mục 3.6). B bỏ ngày cuối chuỗi vì `rainfall_forecast_next` null |
| `flood_alerts` | **1.139** dòng, chỉ kịch bản B | 2,08% số dự báo B |
| Topic `flood-alerts` | offset cuối **1.139** | Bằng `flood_alerts`: không có cảnh báo gửi trùng |

**Hiệu năng** (`pipeline_metrics`, bỏ lô 0 và lô rỗng):

| Tầng | Số lô | Bản ghi | Độ trễ trung bình từ `sent_at` | Tốc độ xử lý trung bình |
|---|---|---|---|---|
| Bronze | 112 | 55.150 bản tin | 6,3 s | 107 bản tin/s |
| Silver | 65 | 55.000 dòng (lô 0 giữ 150 dòng, 3 ngày đầu) | 26,0 s | 137 dòng/s |
| Gold | 65 | 109.650 dòng dự báo (A + B) | 35,6 s | 182 dòng/s |

Mọi tầng xử lý nhanh hơn tốc độ đến (50 bản tin/s), nên hệ thống theo kịp luồng. Silver và Gold ít lô hơn Bronze vì một lô Silver + Gold dài hơn trigger 10 s: Spark gộp dữ liệu tồn thành lô lớn hơn, không mất dữ liệu (mục 3.6).

**Đánh giá so với ground truth** (tập test 01/01/2022 → 31/12/2024, ghép theo (`station_id`, ngày); script ở README mục 7.6, bước E):

| Chỉ số | Streaming (lần chạy này) | Đối chiếu |
|---|---|---|
| Số dòng Silver được đánh giá | 54.800 | 50 trạm × 1.096 ngày |
| RMSE mực nước, ngày có số đo: thô → sau Kalman | **1,835 → 0,422 m** | Kalman batch (TV2): 1,835 → 0,422 m |
| RMSE sau Kalman, mọi ngày (kể cả ngày mất số liệu) | **0,498 m** | TV2: 0,498 m |
| Bắt lỗi cảm biến (`fault_flag` so với `fault_type` ∈ {`spike`, `stuck`, `drift`, `dropout`}): Precision / Recall | **0,874 / 0,760** | TV2: 0,873 / 0,760 |
| Số ngày dự báo B / số ngày ngập thật / số cảnh báo | 54.800 / 1.291 (2,36%) / 1.139 (2,08%) | |
| Cảnh báo (`flood_alerts` so với `flood_event_occurred` của ngày được dự báo): Precision / Recall | **1,000 / 0,882** (TP 1.139, FP 0, FN 152) | Mục tiêu chọn ngưỡng trên validation: Recall ≥ 0,90 (mục 7.1) |

**Nhận xét:**

- **Kalman streaming khớp batch:** RMSE trùng tới 3 chữ số; Precision lệch 0,001 do luồng bắt đầu với trạng thái ban đầu từ 25/12/2021 thay vì chạy tiếp từ năm 2000. Trạng thái giữ giữa các lô và việc gộp lô không làm sai kết quả lọc.
- **Cảnh báo không có báo động giả** (Precision 1,000): kịch bản B dùng lượng mưa thật ngày t+1 làm "dự báo" (mục 3), và nhãn ngập gần như do mưa lớn quyết định. Đây là **cận trên**; với dự báo mưa có sai số, Precision sẽ thấp hơn.
- **Recall 0,882 thấp hơn mục tiêu 0,90:** 152 ngày ngập bị bỏ sót. Ngưỡng chọn trên validation với mực nước thật, trong luồng mô hình nhận `level_filtered` (sai số ~0,4–0,5 m) và tập test là giai đoạn khác. TV3 phân tích nguyên nhân (mục 10, #10).
- Kịch bản A không phát cảnh báo (mục 4.1); dự báo của A lưu trong `predictions` để đối chứng.

---

## 4. Topic Kafka ✅

| Topic | Key | Số partition | Replication | Giá trị | Ghi bởi | Đọc bởi |
|---|---|---|---|---|---|---|
| `sensor-raw` | `station_id` | 5 | 1 | Bản tin mục 3 | Producer (TV1) | Spark Streaming (TV1) |
| `flood-alerts` | `station_id` | 1 | 1 | Cảnh báo mục 4.1 | Spark Streaming tầng Gold (TV1, dùng module `ml/` của TV3) | Dashboard (TV2) |
| `sandbox` | tùy ý | 5 | 1 | Tùy ý | Bất kỳ ai | Bất kỳ ai |

- **Key = `station_id` là bắt buộc** với `sensor-raw` và `flood-alerts`: Kafka đưa mọi bản tin cùng key vào cùng một partition và giữ nguyên thứ tự **trong partition**. Kalman filter xử lý tuần tự theo thời gian của từng trạm nên cần đúng thứ tự này.
- Kafka **không** giữ thứ tự giữa các partition; xử lý theo thời gian phải dựa vào `event_time` (và watermark), không dựa vào thứ tự nhận bản tin.
- `sandbox` dành riêng cho thử nghiệm. **Không gửi dữ liệu thử vào `sensor-raw` hay `flood-alerts`.**
- Tắt tự tạo topic (`auto.create.topics.enable=false`). Ba topic trên được container `kafka-init` tạo tự động mỗi lần khởi động (`--if-not-exists`).
- Replication = 1 vì cụm chỉ có 1 broker (môi trường phát triển); không có dự phòng khi broker hỏng.
- Topic nội bộ `__consumer_offsets` (50 partition) do Kafka tự tạo để lưu offset của các consumer group; không đọc/ghi trực tiếp.

### 4.1. Bản tin cảnh báo: topic `flood-alerts` ✅

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `station_id` | string | Mã trạm |
| `event_time` | string (ISO 8601) | Ngày được dự báo ngập (t+1) |
| `scenario` | string | `A` hoặc `B` |
| `flood_prob` | double | Xác suất ngập do mô hình dự báo |
| `threshold` | double | Ngưỡng cảnh báo đang áp dụng |
| `created_at` | string (ISO 8601, ms) | Thời điểm sinh cảnh báo |

- Định dạng JSON, key = `station_id`, đúng 6 trường trên.
- **Chỉ phát cảnh báo của kịch bản B** (bài toán chính). Kịch bản A chỉ dùng để đối chứng, lưu trong bảng `predictions`.
- Phát khi `flood_prob ≥ threshold`; ngưỡng lấy từ `ml/artifacts/thresholds.yaml`.
- Kafka không chống trùng: khi job xử lý lại một lô sau sự cố, cảnh báo có thể được phát lại. Bên nhận loại trùng theo (`station_id`, `event_time`, `scenario`).

**Ví dụ:**

```json
{"station_id": "ASIA_0003", "event_time": "2024-07-09T00:00:00Z", "scenario": "B", "flood_prob": 0.996586, "threshold": 0.958891, "created_at": "2026-12-05T17:13:31.890Z"}
```

---

## 5. File ground truth (đánh giá lỗi cảm biến) ✅

- Do module nhiễu `common/noise.py` (TV1) sinh ra cùng file bản tin, ở `data/noisy/<version>/ground_truth.parquet` (hiện tại `v1`). Ai chạy lại cũng ra kết quả giống hệt nhờ seed cố định:
  `docker exec spark-master python3 /opt/app/common/noise.py`
- **Chỉ dùng để đánh giá**; không bao giờ đưa vào luồng Kafka hay làm đầu vào mô hình.
- Khi đánh giá: nối (join) với kết quả tầng Silver theo `message_id`, rồi so `level_filtered` với `level_true` (RMSE) và `fault_flag` với `fault_type` (Precision/Recall). Bảng `sensor_readings`, `predictions`, `flood_alerts` không có `message_id`: nối theo (`station_id`, ngày của `event_time` theo UTC). Kết quả đánh giá lần chạy toàn bộ: mục 3.7.

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| `message_id` | string | Khóa để nối với bản tin |
| `station_id` | string | Mã trạm |
| `event_time` | string (ISO 8601) | Thời điểm đo |
| `level_true` | double | Mực nước gốc chưa nhiễu (`river_level_m`) |
| `flood_event_occurred` | int (0/1) | Nhãn ngập gốc. Dùng làm nhãn khi huấn luyện/đánh giá mô hình trên dữ liệu nhiễu hoặc đã lọc |
| `level_noisy` | double (null được) | Giá trị đã gửi đi trong bản tin |
| `fault_type` | string | Một trong các giá trị ở mục 6 |
| `fault_id` | string (null được) | Mã của một **đợt lỗi** (ví dụ `ASIA_0001_stuck_03`, một đợt `stuck` kéo dài 10 ngày), để đánh giá theo sự kiện. Null khi `fault_type = none` |
| `noise_version` | string | Phiên bản bộ tham số nhiễu đã sinh ra dữ liệu (`v1`) |

**Quy tắc cho dữ liệu nhiễu và ground truth ✅** (code đặc trưng của `ml/` đếm cửa sổ theo số dòng, nên phải tuân thủ):

- Mỗi trạm có **đúng 1 dòng cho mỗi ngày** trong toàn bộ 2000–2024 (456.600 dòng), không trùng (`station_id`, `event_time`).
- Lỗi `missing` và `dropout`: **giữ dòng**, `level_noisy` / `water_level_m` = null. Producer vẫn gửi bản tin cho ngày đó. **Không xóa dòng.**
- Mỗi dòng mang tối đa một `fault_type`; các đợt lỗi không chồng lên nhau.
- Mực nước sau khi gắn nhiễu không âm.
- Nhiễu áp dụng cho toàn bộ giai đoạn (train, validation, test).

### 5.1. File bản tin nhiễu `readings.parquet` ✅

`data/noisy/<version>/readings.parquet`: 456.600 dòng, là nguồn của Producer. Giống bản tin mục 3 nhưng **chưa có** `schema_version`, `sent_at` (Producer thêm lúc gửi).

| Cột | Kiểu | Null? |
|---|---|---|
| `message_id`, `station_id` | string | Không |
| `event_time` | timestamp (UTC, micro giây) | Không |
| `rainfall_mm`, `soil_moisture_percent` | double | Không |
| `rainfall_forecast_next` | double | Có (ngày cuối mỗi trạm) |
| `monsoon_season` | int | Không |
| `water_level_m` | double | Có (`missing`, `dropout`) |

*(v0.9)* `noise.py` ghi Parquet với `coerce_timestamps="us"`: `event_time` (cả trong `ground_truth.parquet`) ở độ chính xác **micro giây**, kiểu timestamp chuẩn của Spark, nên Spark đọc trực tiếp (`spark.read.parquet`); `common/spark_utils.read_noisy` vẫn dùng được. Giá trị không đổi so với bản ghi ở nano giây, nên vẫn là `v1`.

Huấn luyện/đánh giá mô hình trên dữ liệu nhiễu: nối `readings` với `ground_truth` theo (`station_id`, `event_time`); đầu vào `water_level_m`, nhãn `level_true` và `flood_event_occurred`.

---

## 6. Danh sách loại lỗi cảm biến (`fault_type`) ✅

| Giá trị | Mô tả | Nguyên nhân ngoài thực tế |
|---|---|---|
| `none` | Giá trị thật + nhiễu Gauss nhỏ | Sai số đo bình thường |
| `spike` | Một ngày nhảy vọt bất thường | Nhiễu điện, sét, vật trôi va vào cảm biến |
| `missing` | Một ngày bị null | Mất gói tin khi truyền |
| `dropout` | Null nhiều ngày liên tiếp | Hết pin, mất kết nối kéo dài |
| `stuck` | Giá trị đứng yên nhiều ngày | Cảm biến treo, gửi lặp giá trị cuối |
| `drift` | Giá trị lệch dần, rồi trở lại khi hiệu chuẩn | Cảm biến lão hóa, bám bẩn, lệch mốc |

**Quyết định ✅:** chỉ gắn nhiễu và lỗi cho `water_level_m`; `rainfall_mm` giữ nguyên, vì lượng mưa là biến điều khiển của Kalman filter. Cảm biến mưa bị nhiễu đưa vào hướng phát triển.

### 6.1. Tham số sinh lỗi: noise v1 ✅ (TV2 đã chạy Kalman trên v1, xác nhận dùng v1)

Lưu trong file cấu hình `common/noise_config.yaml`, **không viết cứng trong code**. Đổi tham số thì tăng `version` (`v2`…) để dữ liệu ghi ra thư mục mới, không ghi đè phiên bản cũ.

| Loại | Tham số | Giá trị v1 | Ghi chú |
|---|---|---|---|
| Nhiễu Gauss (mọi ngày) | độ lệch chuẩn σ | σ = 5 × (1 − `data_quality_score`) **của từng ngày**: 0,05–0,6 m, trung bình ~0,33 m | `data_quality_score` thay đổi theo ngày (0,88–0,99). Hệ số 5 là giả định của nhóm (khá bi quan) |
| `spike` | tỷ lệ ngày; độ lớn | 1% số ngày; ±(3–8) m, dấu ngẫu nhiên | Spike âm không giảm quá 80% mực nước thật |
| `missing` | tỷ lệ ngày | 3% số ngày | |
| `dropout` | tần suất; độ dài | 1 đợt/trạm/năm; 3–15 ngày | |
| `stuck` | tần suất; độ dài | 1 đợt/trạm/năm; 5–15 ngày | Lặp lại giá trị đo của ngày ngay trước đợt |
| `drift` | số trạm; tần suất; độ dài; độ lệch | 10/50 trạm; 1 đợt/năm; 30–60 ngày; lệch tuyến tính tới ±(1–2) m rồi trở về 0 | 10 trạm để tập test có ~30 đợt |
| Đặt lỗi | | Lỗi dài đặt trước, mỗi năm 1 đợt, nằm trọn trong năm; lỗi một ngày đặt vào ngày trống; các đợt cách nhau ≥ 1 ngày; seed riêng mỗi trạm `[42, chỉ số trạm]` | |

Mục tiêu: khoảng **8–12% bản tin bất thường**, và mỗi loại lỗi có **ít nhất vài chục đợt** trong tập test 2022–2024 để Precision/Recall có ý nghĩa thống kê.

**Kết quả v1:** 11,66% ngày bất thường (missing 3,00%, stuck 2,74%, drift 2,50%, dropout 2,43%, spike 1,00%). Số đợt trong tập test: drift 30, dropout 150, stuck 150, spike 539, missing 1.651. Sai số ngày `none`: trung bình 0,000 m, độ lệch chuẩn 0,363 m.

**Giới hạn:** lỗi rải đều theo thời gian, không gắn với mùa mưa hay đợt lũ (thực tế cảm biến hay hỏng hơn khi bão lũ); ở đỉnh lũ (100–200 m) spike 3–8 m gần như không nhìn thấy.

---

## 7. Hàm Kalman filter (TV2 viết, TV1 nhúng vào Spark) ✅

- Dạng hàm: nhận và trả về **pandas DataFrame của một trạm**, để dùng được với `applyInPandas` (batch) và `applyInPandasWithState` (streaming).
- **Đầu vào:** `station_id`, `event_time`, `rainfall_mm`, `water_level_m` (có thể null), sắp xếp tăng dần theo `event_time`.
- **Đầu ra:** giữ các cột đầu vào, thêm:

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `level_filtered` | double | Mực nước sau lọc (có giá trị cả khi đầu vào null) |
| `innovation` | double (null được) | Giá trị đo − giá trị bộ lọc dự đoán |
| `innovation_z` | double (null được) | Innovation chuẩn hóa theo độ lệch chuẩn dự đoán |
| `fault_flag` | int (0/1) | 1 nếu bộ phát hiện đánh dấu cảm biến bất thường |
| `fault_reason` | string | *(bổ sung v0.6)* Lý do gắn cờ: `spike`, `stuck`, `drift`, `dropout` (ghép bằng dấu phẩy nếu nhiều); rỗng khi bình thường (bảng `sensor_readings` lưu `NULL`) |

- **Cài đặt ✅:** `common/kalman.py` — `make_batch_fn(cfg)` cho `applyInPandas`, `make_stateful_fn(cfg, cols)` cho `applyInPandasWithState`, `output_schema(input_schema)` trả về schema đầu ra (giữ mọi cột đầu vào + 5 cột trên). Hướng dẫn nhúng: `docs/tv2_huong_dan.md`.
- **Nhúng vào pipeline ✅** *(v0.8)*: `streaming/silver.py` (mục 3.5). `streaming/tv2_kalman_stream.py` là bản mẫu và bài kiểm thử "streaming trùng khớp batch" của TV2, dùng `--source file`. *(v0.10)* Chế độ `--source kafka` có tham số `--topic` (mặc định `sensor-raw`; khi thử dùng `--topic sandbox`); phần so khớp với batch gọi `filter_station` cho từng trạm (không dùng `groupby().apply`, hết `DeprecationWarning` của pandas).
- **Trạng thái giữ giữa các lô (streaming):** `STATE_DDL` = `x`, `P`, `anomaly_run` (số ngày bất thường liên tiếp), `last_event_ms` (event_time cuối đã xử lý, epoch ms) và các biến của bộ phát hiện `last_z`, `flat_run`, `null_run`, `ewma`, `bias_m`. Bản tin có `event_time` ≤ `last_event_ms` bị bỏ qua (phát lại an toàn).
- **Tham số theo trạm ✅** (`a`, `b_rain`, `b_log`, `c_month[12]`, `s_month[12]`, `q_rain`, `q_log`, `r`) và ngưỡng phát hiện: `common/kalman_params.json`, sinh bởi `streaming/tv2_kalman_fit.py` từ noise v1, ước lượng **chỉ trên tập train 2000–2018**.
- Hàm dùng tháng của `event_time` (UTC) để lấy hệ số mùa vụ, nên job phải chạy với `spark.sql.session.timeZone = UTC`.

### 7.1. Module học máy (TV3 viết, TV1 nhúng vào tầng Gold) ✅

| Thành phần | Quy định |
|---|---|
| Mô hình | `ml/artifacts/models/{reg,clf}_scenario_{A,B}/`: Spark `PipelineModel` (Imputer → VectorAssembler → mô hình), huấn luyện offline (mục 2.4) |
| Ngưỡng cảnh báo | `ml/artifacts/thresholds.yaml`, chọn trên tập validation (Recall ≥ 0,90, Precision cao nhất) |
| Đặc trưng | `compute_gold_features(df, level_col="level_filtered")` trong `ml/inference.py`. Đầu vào: `station_id`, `event_time`, `rainfall_mm`, `soil_moisture_percent`, cột mực nước `level_col`, `rainfall_forecast_next`, `monsoon_season` (tùy chọn). Hàm **không** cần nhãn t+1 |
| Dự báo | `FloodPredictor(scenarios=("A", "B")).predict(df, scenarios=None, alert_scenarios=("B",))` trả về (`predictions_df`, `alerts_df`). Mỗi kịch bản chạy **cả hai** mô hình: hồi quy cho `level_pred` (mực nước t+1), phân loại cho `flood_prob`; `event_time` đầu ra đã cộng 1 ngày (ngày t+1). *(v0.10)* `alerts_df` chỉ gồm các kịch bản trong `alert_scenarios` (mặc định chỉ B, mục 4.1), dòng có `flood_prob` ≥ ngưỡng; không có kịch bản nào thì trả DataFrame rỗng đúng 5 cột. Muốn so sánh cả A: `alert_scenarios=("A", "B")` |
| Ghi kết quả | `write_predictions_to_pg`, `write_alerts_to_pg` (idempotent, `ON CONFLICT DO NOTHING`), `write_alerts_to_kafka(alerts_df, topic=...)` (mặc định `flood-alerts`; khi thử dùng `sandbox`). *(v0.10)* Hai hàm ghi PostgreSQL gửi `event_time` dạng chuỗi ISO 8601 kèm múi giờ (`yyyy-MM-dd'T'HH:mm:ss.SSSXXX`), không phụ thuộc múi giờ của container |
| Cảnh báo dựa trên phân loại | Cảnh báo so `flood_prob` (phân loại) với ngưỡng, không suy từ `level_pred` (hồi quy): dataset không có mực nước báo động cho từng trạm, nhãn ngập gần như là ngưỡng của lượng mưa, và ngưỡng xác suất chỉnh được theo mục tiêu Recall ≥ 0,90. `level_pred` dùng cho dashboard và đánh giá RMSE/MAE |

**Lịch sử cho đặc trưng trong luồng:** đặc trưng dùng tối đa 6 ngày trước (`rain_lag_2`, `rain_sum_7d`, `level_lag_1`). Mỗi micro-batch, tầng Gold đọc **6 ngày trước** lô từ bảng `sensor_readings`, gộp với dữ liệu mới, gọi `compute_gold_features`, rồi **chỉ dự báo cho các dòng mới** có đủ lịch sử. Các ngày đầu chuỗi chưa đủ lịch sử thì không dự báo. Cài đặt: `streaming/gold.py` *(v0.9)*, chi tiết ở mục 3.6.

**Kiểm thử chấp nhận:** mỗi khi `ml/artifacts/` thay đổi, TV1 chạy `docker exec spark-master /opt/spark/bin/spark-submit /opt/app/ml/test_inference_docker.py --send-sandbox` trên cụm; chạy được mới merge vào `main`. Thêm `--write-pg` để thử cả việc ghi PostgreSQL: kết quả đúng là `flood_alerts` chỉ có kịch bản B và `event_time` có giờ `00:00:00+00`. Tùy chọn này ghi vào **bảng thật**, nên phải dọn sau khi thử (README mục 7.5). *(v0.10)* Script không đặt `spark.sql.shuffle.partitions` trong code (mục 2.4).

---

## 8. Cơ sở dữ liệu PostgreSQL ✅

Câu lệnh tạo bảng: `infra/postgres/init/01_schema.sql`, chạy tự động khi database được khởi tạo lần đầu (volume `pg_data` còn rỗng). Sửa file này sau khi database đã tồn tại thì **phải** tạo lại database (`docker compose down -v`, mất toàn bộ dữ liệu) hoặc chạy lại thủ công bằng `psql`.

### 8.1. Các bảng

| Bảng | Cột | Khóa chính | Khóa ngoại | Ghi bởi | Đọc bởi |
|---|---|---|---|---|---|
| `stations` | `station_id`, `station_name`, `basin`, `country`, `lat`, `lon` | `station_id` | — | TV1: `infra/postgres/init/03_seed_stations.sql`, sinh từ `stations_clean.csv` của TV2 | Dashboard, Spark (tầng Silver lấy `basin`) |
| `sensor_readings` | `station_id`, `event_time`, `rainfall_mm`, `level_raw`, `level_filtered`, `innovation`, `fault_flag`, `fault_reason`, `sent_at`, `ingested_at` | (`station_id`, `event_time`) | `station_id` → `stations` | Tầng Silver `streaming/silver.py` (TV1 + hàm TV2, mục 3.5) | Dashboard; tầng Gold (lịch sử 7 ngày) |
| `predictions` | `station_id`, `event_time`, `scenario`, `level_pred`, `flood_prob`, `created_at` | (`station_id`, `event_time`, `scenario`) | `station_id` → `stations` | Tầng Gold `streaming/gold.py` (TV1, module `ml/` của TV3, mục 3.6) | Dashboard |
| `flood_alerts` | `station_id`, `event_time`, `scenario`, `flood_prob`, `threshold`, `created_at` | (`station_id`, `event_time`, `scenario`) | `station_id` → `stations` | Tầng Gold `streaming/gold.py` (TV1, module `ml/` của TV3, mục 3.6) | Dashboard |
| `pipeline_metrics` | `id`, `batch_id`, `stage`, `records`, `throughput_rps`, `latency_ms`, `measured_at` | `id` (tự tăng) | — | TV1 | Báo cáo |

Ghi chú về cột:

- `event_time` trong `predictions` và `flood_alerts` là **ngày được dự báo** (t+1), không phải ngày chạy mô hình.
- `predictions` lưu cả kịch bản A và B; `flood_alerts` chỉ chứa kịch bản B (mục 4.1).
- `level_raw` = giá trị đo đã gắn nhiễu (`water_level_m` của bản tin), cho phép null.
- `fault_reason` *(v0.8)*: lý do gắn cờ của bộ phát hiện (mục 7), `NULL` khi bình thường.
- `sent_at` (từ bản tin) và `ingested_at` (database tự điền `now()`) dùng để tính độ trễ: `ingested_at − sent_at`.
- `stage` trong `pipeline_metrics`: `bronze`, `silver` hoặc `gold`, để đo riêng từng tầng. `records`: số bản tin hợp lệ của lô; `throughput_rps` = `records` / thời gian xử lý lô (giây); `latency_ms`: độ trễ trung bình `ingested_at − sent_at` (từ lúc Producer gửi đến lúc tầng đó ghi xong). Với `silver`, mốc cuối là lúc tầng Silver ghi xong PostgreSQL, tức độ trễ đầu–cuối Producer → database. Với `gold` *(v0.9)*, `records` là số dòng dự báo (A + B) và mốc cuối là lúc Gold ghi xong dự báo, cảnh báo. Lô đầu tiên sau khi job khởi động có độ trễ lớn nếu đọc bản tin tồn đọng.

### 8.2. Ràng buộc dữ liệu

| Ràng buộc | Nội dung |
|---|---|
| `CHECK` | `lat` ∈ [−90, 90]; `lon` ∈ [−180, 180]; `rainfall_mm` ≥ 0; `fault_flag` ∈ {0, 1}; `scenario` ∈ {`A`, `B`}; `flood_prob`, `threshold` ∈ [0, 1]; `records` ≥ 0 |
| Khóa ngoại | Chỉ ghi được dữ liệu của trạm đã có trong `stations` |
| Khóa chính | Không có hai dòng trùng (trạm, thời điểm[, kịch bản]) |

### 8.3. Chỉ mục

| Chỉ mục | Phục vụ truy vấn |
|---|---|
| Khóa chính của từng bảng (tự động) | Theo trạm và khoảng thời gian |
| `idx_readings_event_time` | Tất cả các trạm tại một thời điểm (bản đồ dashboard) |
| `idx_readings_faults` (partial, `fault_flag = 1`) | Danh sách cảm biến bất thường |
| `idx_predictions_event_time` | Dự báo theo ngày |
| `idx_alerts_created_at` (giảm dần) | Cảnh báo mới nhất |

### 8.4. Quy tắc ghi dữ liệu

- **Ghi idempotent:** mọi thành phần ghi vào `sensor_readings`, `predictions`, `flood_alerts` dùng `INSERT ... ON CONFLICT DO NOTHING` (hoặc `DO UPDATE` khi cần ghi đè), để xử lý lại một lô sau sự cố không tạo bản ghi trùng.
- **Thứ tự nạp:** bảng `stations` phải có đủ 50 trạm **trước khi** pipeline chạy, do ràng buộc khóa ngoại. `03_seed_stations.sql` tự chạy khi database khởi tạo lần đầu; với database đã có, chạy tay: `docker exec postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -f /docker-entrypoint-initdb.d/03_seed_stations.sql'` (idempotent nhờ `ON CONFLICT (station_id) DO UPDATE`). File sinh từ `stations_clean.csv`; lệnh sinh lại ở README mục 7.5.
- **Thêm cột vào bảng đã có dữ liệu:** `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ...` trên database đang chạy, đồng thời sửa `01_schema.sql` để database tạo mới có cùng cấu trúc (ví dụ `fault_reason` ở v0.8).
- **Thứ tự xóa:** xóa bảng con (`sensor_readings`, `predictions`, `flood_alerts`) trước, bảng `stations` sau.
- Cẩn thận với `docker compose down -v`: lệnh này xóa volume `pg_data`, tức là xóa toàn bộ dữ liệu database.

---

## 9. Lưu trữ file ✅

| Đường dẫn | Nội dung | Định dạng |
|---|---|---|
| `data/raw/` | `station_daily_data_full.csv` gốc | CSV, phân cách `;` |
| `data/raw/stations_clean.csv` | 50 trạm đã sửa tọa độ, quốc gia (TV2 cung cấp; cột `station_id,station_name,basin,country,lat,lon`, phân cách `,`, UTF-8) | CSV |
| `data/lake/clean/station_daily/` | *(v0.6)* Dữ liệu gốc đã làm sạch (giá trị thật), từ `tv2_clean_dataset.py` | Parquet, partition theo `basin` |
| `data/lake/silver_batch/` | *(v0.6)* Kết quả Kalman dạng batch trên noise v1 cho toàn bộ 2000–2024 (TV3 dùng cho thí nghiệm nhiễu vs đã lọc) | Parquet, partition theo `basin` |
| `data/noisy/<version>/` | `readings.parquet` (bản tin nhiễu, mục 5.1), `ground_truth.parquet` (mục 5) | Parquet |
| `data/lake/bronze/` | Bản tin hợp lệ từ Kafka, kèm metadata Kafka (mục 3.3) | Parquet, partition theo `ingest_date` |
| `data/lake/bronze_deadletter/` | Bản tin vi phạm schema: chuỗi gốc + lý do (mục 3.3) | Parquet, partition theo `ingest_date` |
| `data/lake/_<topic>/` | Kết quả chạy thử trên topic khác `sensor-raw` (ví dụ `_sandbox/bronze`); xóa sau khi thử | Parquet |
| `data/lake/silver/` | Dữ liệu đã lọc Kalman + cờ lỗi, ghi bởi `streaming/silver.py` (mục 3.5) | Parquet, partition theo `basin` |
| `data/lake/gold/` | `predictions/`: dự báo A, B (partition theo `basin`); `alerts/`: cảnh báo kịch bản B (không phân vùng). Ghi bởi `streaming/gold.py` (mục 3.6) | Parquet |
| `data/lake/_gold_smoke_test/` | *(v0.9)* Kết quả của `ml/test_inference_docker.py`; xóa được | Parquet |
| `data/lake/_checkpoints/<tên-job>/` | Checkpoint của từng truy vấn Spark Streaming: `bronze_<topic>` (offset Kafka), `silver_<topic>` (file Bronze đã đọc + trạng thái Kalman) | Do Spark quản lý |
| `data/eda/`, `data/reports/` | *(v0.8)* Bảng thống kê EDA, bảng điểm Kalman của TV2 | CSV, JSON |
| `data/lake/silver_stream/`, `data/noisy/stream_input/` | *(v0.8)* Kết quả kiểm thử của `tv2_kalman_stream.py`; xóa được | Parquet |
| `infra/postgres/init/` | Script khởi tạo database: `01_schema.sql` (bảng), `02_grafana_reader.sh` (user chỉ đọc), `03_seed_stations.sql` (50 trạm) | SQL, shell |
| `infra/spark/` | `Dockerfile` và `spark-defaults.conf` của image Spark | Dockerfile, properties |
| `common/schemas/` | Schema máy đọc được của các topic (`sensor_raw.v1.json`) | JSON Schema |
| `common/noise_config.yaml`, `common/noise.py` | Tham số và module sinh nhiễu (chạy trong container Spark) | YAML, Python |
| `producer/producer.py` | Producer phát lại dữ liệu nhiễu vào Kafka (chạy trên máy) | Python |
| `streaming/pipeline.py`, `bronze.py`, `silver.py`, `gold.py` | *(v0.8, v0.9)* Pipeline streaming của TV1 (mục 2.4, 3.3, 3.5, 3.6) | Python |
| `streaming/tv2_*.py` | Job của TV2: làm sạch dữ liệu, ước lượng tham số Kalman, Kalman dạng batch, mẫu streaming | Python |
| `common/kalman.py`, `kalman_fit.py`, `kalman_params.json`, `spark_utils.py` | Hàm Kalman, ước lượng tham số, tham số 50 trạm, tiện ích Spark (TV2, mục 7) | Python, JSON |
| `ml/artifacts/` | Mô hình đã huấn luyện và `thresholds.yaml` (đưa lên Git, `.gitattributes` đánh dấu `binary`) | Spark PipelineModel, YAML |
| `ml/reports/` | Kết quả đánh giá, biểu đồ | CSV, PNG |

Thư mục `data/` không đưa lên Git; mỗi thành viên tự đặt file gốc và tự sinh lại dữ liệu nhiễu nhờ seed cố định.

File trong `ml/artifacts/` phải giữ nguyên từng byte: Spark kiểm tra checksum (file `.crc`) khi nạp mô hình, nên Git không được đổi ký tự xuống dòng. `.gitattributes` có dòng `ml/artifacts/** binary`.

---

## 10. Các điểm chưa chốt

| # | Nội dung | Người quyết định | Hạn |
|---|---|---|---|
| 2 | ~~Tham số sinh lỗi (mục 6.1); timestamp nano giây trong `noise.py`~~ ✅ v0.9: `noise.py` ghi micro giây (mục 5.1) | TV1 | — |
| 4 | ~~Định dạng file `stations_clean.csv`; `03_seed_stations.sql`~~ ✅ v0.8: đã có `infra/postgres/init/03_seed_stations.sql` (mục 8.4) | TV1 | — |
| 8 | ~~Tầng Gold: nguồn lịch sử và các cột cần~~ ✅ v0.9: đọc từ `sensor_readings`, chỉ cần mưa và `level_filtered` (mục 3.6) | TV1 + TV3 | — |
| 9 | *(v0.10)* `ml/config.py`: `DATA_SILVER_DIR` đang trỏ `data/lake/silver/` (chỉ có giai đoạn 2022–2024 do pipeline ghi). Thí nghiệm theo lô "nhiễu vs đã lọc" nên đọc `data/lake/silver_batch/` (2000–2024, TV2) | TV3 | Trước khi viết chương đánh giá |
| 10 | *(v0.10)* Đánh giá mô hình trên đầu vào **đã lọc**: mô hình huấn luyện với mực nước thật, trong luồng nhận `level_filtered` (sai số ~0,42 m). ✅ *(v0.11)* TV1 đã có số liệu (mục 3.7): cảnh báo B Precision 1,000, Recall 0,882 (mục tiêu ≥ 0,90). **Còn lại:** TV3 phân tích phần Recall thiếu (do đầu vào đã lọc, do ngưỡng hay do khác giai đoạn), so với Recall trên test khi dùng mực nước thật; tính RMSE/MAE của `level_pred` | TV3 | Trước khi viết chương đánh giá |

---

## 11. Lịch sử thay đổi

| Phiên bản | Ngày | Người sửa | Nội dung |
|---|---|---|---|
| v0.1 | 17/11/2026 | TV1 | Bản đầu tiên |
| v0.2 | 17/11/2026 | TV1 | Thêm mục 2 (môi trường, điểm kết nối, biến `.env`); thêm mục 3.1 (kiểm tra schema); thêm topic `sandbox`, ghi chú thứ tự partition và `kafka-init`; mở rộng mục 8 (PostgreSQL): thêm cột `sent_at`, `stage`, `id`, khóa chính, khóa ngoại, ràng buộc CHECK, chỉ mục, quy tắc ghi idempotent; đánh số lại các mục |
| v0.3 | 24/11/2026 | TV1 | Thêm Spark vào mục 2.1, 2.2; thêm mục 2.4 (quy tắc chạy job Spark, đường dẫn trong container, cấu hình mặc định, checkpoint); quy ước tên cột không trùng từ khóa SQL, tiền tố `kafka_` (mục 1); thêm đường dẫn checkpoint và `infra/spark/` (mục 9); cập nhật mục 10 |
| v0.4 | 06/12/2026 | TV1 | Chốt Grafana (mục 2.1–2.3); thêm mount `./ml`, cách chạy module `ml/` trên cụm, ngoại lệ huấn luyện offline, quy tắc tạo SparkSession (mục 2.4); chốt `monsoon_season` (mục 3) và topic `flood-alerts`: chỉ kịch bản B (mục 4.1); thêm `flood_event_occurred` vào ground truth và quy tắc dữ liệu nhiễu 1 dòng/ngày, lỗi mất số liệu là null (mục 5); thêm mục 7.1 (module học máy, lịch sử 7 ngày ở tầng Gold, kiểm thử chấp nhận); cập nhật bên ghi bảng `predictions`, `flood_alerts` (mục 8.1); thêm `ml/artifacts`, `ml/reports` (mục 9); cập nhật mục 10 |
| v0.5 | 06/12/2026 | TV1 | Thêm thư viện venv (mục 2.1); làm rõ `rainfall_forecast_next` là đầu vào giả lập dự báo thời tiết (mục 3); Producer kiểm tra JSON Schema `sensor_raw.v1.json` (mục 3.1); thêm mục 3.2 (Producer); đường dẫn `data/noisy/<version>/`, cột `noise_version`, thêm mục 5.1 (`readings.parquet`); chốt tham số noise v1 và kết quả (mục 6.1); thêm file của module nhiễu và Producer (mục 9); đóng việc 5 (schema) và 7 (`station_name` đã xác nhận đúng với `01_schema.sql`) ở mục 10 |
| v0.6 | 07/12/2026 | TV1 | Quy tắc checkpoint: một checkpoint cho một job, xóa checkpoint sau `docker compose down` (mục 2.4); kiểm tra schema phía Spark đã xong (mục 3.1); thêm mục 3.3 (tầng Bronze: quy tắc hợp lệ, cột, dead-letter, phân vùng theo `ingest_date` và lý do); giải thích các cột `pipeline_metrics` (mục 8.1); Bronze phân vùng theo `ingest_date`, thêm `bronze_deadletter/` và thư mục chạy thử (mục 9) |
| v0.6 | 07/12/2026 | TV2 | Mục 6.1: xác nhận noise v1; mục 7: chốt cài đặt hàm Kalman, thêm cột `fault_reason`, liệt kê trạng thái streaming và file tham số `common/kalman_params.json`; mục 9: chốt định dạng `stations_clean.csv`, thêm `data/lake/clean/`, `data/lake/silver_batch/`; mục 10: đóng #2 (còn việc ghi timestamp micro giây), cập nhật #4 |
| v0.7 | 08/12/2026 | TV1 | Thêm mục 3.4: luồng xử lý của tầng Bronze, bảng so sánh ba tầng Bronze/Silver/Gold (dữ liệu, xử lý, nơi lưu, ý nghĩa nghiệp vụ, người dùng) và nguyên tắc chung |
| v0.8 | 09/12/2026 | TV1 | Pipeline Bronze + Silver chạy trong một ứng dụng `streaming/pipeline.py`, bắt buộc `spark.sql.shuffle.partitions = 10`, checkpoint Silver giữ nguyên sau `docker compose down` (mục 2.4); Bronze mỗi lô 1 file, hằng số `BRONZE_DDL` (mục 3.3); khôi phục mục 3.4 (bị mất khi gộp hai bản v0.6 của TV1 và TV2), Silver ✅; thêm mục 3.5 (tầng Silver: nguồn, Kalman có trạng thái, loại trùng ba lớp, ghi Parquet/PostgreSQL, kết quả kiểm thử); mục 7: nơi nhúng hàm Kalman; mục 8.1: cột `fault_reason`, bảng `stations` nạp bằng `03_seed_stations.sql`; mục 8.4: nạp `stations`, thêm cột trên database đã có; mục 9: thêm file và thư mục mới; mục 10: đóng #4, thêm #8; lịch sử: bổ sung dòng v0.6 của TV2 |
| v0.9 | 10/12/2026 | TV1 | Pipeline gồm Gold, tham số `--alert-topic`, `--no-gold`, `--trigger` (mục 2.4); mục 3.4: Gold ✅; mục 3.5: Silver gọi Gold; thêm mục 3.6 (tầng Gold: chạy trong lô Silver, lịch sử từ `sensor_readings`, điều kiện đủ lịch sử, cảnh báo chỉ kịch bản B, topic cảnh báo khi thử, chỉ số, kết quả kiểm thử); mục 5.1: `event_time` ghi ở micro giây; mục 7.1: lịch sử 6 ngày, nơi cài đặt; mục 8.1: bên ghi `predictions`, `flood_alerts`, chỉ số `gold`; mục 9: `gold/predictions/`, `gold/alerts/`, `gold.py`, `_gold_smoke_test/`; mục 10: đóng #2, #8 |
| v0.10 | 10/12/2026 | TV1 | Mục 3.6: `predict()` mặc định chỉ trả cảnh báo B; mục 7: `tv2_kalman_stream.py` có `--topic`, so khớp batch không dùng `groupby().apply`; mục 7.1: tham số `alert_scenarios` của `predict()`, mỗi kịch bản chạy cả hồi quy và phân loại, cảnh báo dựa trên phân loại và lý do, hàm ghi PostgreSQL gửi thời gian kèm múi giờ, `write_alerts_to_kafka` có tham số `topic`, kiểm thử chấp nhận với `--write-pg`, script không đặt `shuffle.partitions` trong code; mục 10: thêm #9 (`DATA_SILVER_DIR` của TV3), #10 (đánh giá mô hình trên `level_filtered`) |
| v0.11 | 10/12/2026 | TV1 | Thêm mục 3.7 (kết quả chạy toàn bộ trên `sensor-raw`: đối soát số dòng, hiệu năng ba tầng, đánh giá Kalman streaming và cảnh báo so với ground truth, nhận xét); mục 3.4: dòng kết quả của ba tầng; mục 5: cách ghép ground truth với bảng PostgreSQL; mục 10: #10 đã có số liệu, còn phần phân tích của TV3 |
