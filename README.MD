# Dự báo mực nước và nguy cơ ngập lụt từ dữ liệu cảm biến IoT

Bài tập lớn môn **Big Data**. Hệ thống giả lập luồng dữ liệu từ các cảm biến mực nước, nâng chất lượng dữ liệu bằng **Kalman filter**, phát hiện cảm biến hỏng, dự báo mực nước và nguy cơ ngập ngày hôm sau, rồi phát cảnh báo sớm và hiển thị trên dashboard theo thời gian thực.

> Tài liệu quy định dữ liệu trao đổi giữa các thành phần: **[CONTRACT.md](CONTRACT.md)**. Đọc file này trước khi viết code.
>
> Phần TV2 (làm sạch + EDA, Kalman filter + phát hiện cảm biến hỏng): **[docs/tv2_huong_dan.md](docs/tv2_huong_dan.md)**, số liệu báo cáo: **[docs/tv2_bao_cao_kalman.md](docs/tv2_bao_cao_kalman.md)**.
>
> Quy trình thực hiện đề tài từ đầu đến cuối (chuẩn bị, chạy, theo dõi, đối soát, đánh giá, lưu kết quả): **mục 7.6**. Tra cứu script và hàm của từng thành viên: **mục 7.7**.

---

## Mục lục

1. [Mục tiêu](#1-mục-tiêu)
2. [Dữ liệu](#2-dữ-liệu)
3. [Kiến trúc hệ thống](#3-kiến-trúc-hệ-thống)
4. [Cấu trúc thư mục](#4-cấu-trúc-thư-mục)
5. [Kiến thức cần nắm về các thành phần](#5-kiến-thức-cần-nắm-về-các-thành-phần)
6. [Cài đặt và khởi chạy](#6-cài-đặt-và-khởi-chạy)
7. [Hướng dẫn sử dụng hạ tầng cho thành viên](#7-hướng-dẫn-sử-dụng-hạ-tầng-cho-thành-viên)
8. [Dịch vụ và địa chỉ kết nối](#8-dịch-vụ-và-địa-chỉ-kết-nối)
9. [Lệnh thường dùng](#9-lệnh-thường-dùng)
10. [Xử lý sự cố thường gặp](#10-xử-lý-sự-cố-thường-gặp)
11. [Bảo mật, tài nguyên và sao lưu](#11-bảo-mật-tài-nguyên-và-sao-lưu)
12. [Quy ước làm việc nhóm](#12-quy-ước-làm-việc-nhóm)

---

## 1. Mục tiêu

- **Thu thập dữ liệu** từ cảm biến mực nước: giả lập luồng dữ liệu IoT bằng Kafka.
- **Nâng chất lượng dữ liệu IoT** bằng Kalman filter (hiệu chỉnh cảm biến).
- **Phát hiện cảm biến hỏng** dựa trên innovation của Kalman filter.
- **Dự báo mực nước và nguy cơ ngập** ngày t+1 từ lượng mưa, gồm hai bài toán:
  - hồi quy mực nước: Persistence, Climatology, Linear Regression, GBT;
  - phân loại ngập / không ngập: Persistence, Logistic Regression, Random Forest;

  mỗi bài toán đánh giá theo hai kịch bản: **A** (chỉ dữ liệu quá khứ) và **B** (có thêm lượng mưa dự báo ngày t+1).
- **Cảnh báo sớm theo thời gian thực** qua topic Kafka `flood-alerts`.
- **Trực quan hóa** dữ liệu và kết quả trên dashboard.

---

## 2. Dữ liệu

Nguồn: ASIA_FLOOD_25YEAR_DATASET, file `station_daily_data_full.csv`: 50 trạm × 9.132 ngày (2000–2024), 10 lưu vực sông châu Á.

| Cột | Ý nghĩa |
|---|---|
| `station_id`, `station_name` | Mã và tên trạm quan trắc |
| `basin`, `country` | Lưu vực sông, quốc gia |
| `latitude`, `longitude` | Tọa độ trạm |
| `date` | Ngày quan trắc |
| `rainfall_mm` | Lượng mưa trong ngày (mm) |
| `river_level_m` | Mực nước sông (m), là giá trị "thật" để giả lập cảm biến |
| `soil_moisture_percent` | Độ ẩm đất (%) |
| `temperature_celsius` | Nhiệt độ (°C) |
| `monsoon_season` | Có thuộc mùa gió hay không (0/1) |
| `data_quality_score` | Điểm chất lượng dữ liệu của trạm |
| `flood_event_occurred` | **Nhãn ngập** (0/1), khoảng 2,2% số ngày |

---

## 3. Kiến trúc hệ thống

```
CSV station_daily_data_full.csv  (dữ liệu "thật")
      │
      ▼
[Module sinh nhiễu common/noise.py]  ← nhiễu Gauss, spike, missing, dropout, stuck, drift (seed 42)
      │   data/noisy/v1/readings.parquet      (số đo cảm biến)
      │   data/noisy/v1/ground_truth.parquet  (đáp án lỗi, KHÔNG gửi vào Kafka)
      ▼
[Producer Python]  ← kiểm tra JSON Schema, gửi theo nhịp (1 giây = 1 ngày)
      │   JSON: message_id, station_id, event_time, sent_at, rainfall_mm,
      │         rainfall_forecast_next, soil_moisture_percent, monsoon_season, water_level_m
      ▼
[Kafka]  topic: sensor-raw  (key = station_id, 5 partition)
      │
      ▼
[Spark Structured Streaming]  streaming/pipeline.py: một ứng dụng, 2 truy vấn (Bronze, Silver) + Gold trong lô Silver
      ├─ Parse + kiểm tra schema           → Bronze (dữ liệu thô) + dead-letter (bản tin lỗi)
      ├─ Kalman filter theo từng trạm      → Silver (dữ liệu đã lọc + cờ cảm biến hỏng), đọc Parquet Bronze
      └─ Đặc trưng + mô hình dự báo        → Gold (dự báo, xác suất ngập), chạy trong lô Silver, lịch sử từ PostgreSQL
               └─ xác suất > ngưỡng ─────→ [Kafka] topic: flood-alerts
      │
      ▼
[PostgreSQL / Parquet]  →  [Dashboard: Grafana, user chỉ đọc]
```

| Thành phần | Vai trò |
|---|---|
| Module sinh nhiễu (`common/noise.py`) | Đọc CSV, gắn nhiễu và lỗi cảm biến theo `noise_config.yaml`, ghi dữ liệu nhiễu và ground truth ra Parquet. Chạy trong container Spark (pandas) |
| Producer (`producer/producer.py`) | Đọc Parquet nhiễu, kiểm tra từng bản tin với JSON Schema, gửi vào Kafka theo nhịp tăng tốc (ví dụ 1 giây = 1 ngày). Chạy trên máy (venv) |
| Kafka | Tầng tiếp nhận: tách rời nguồn và nơi xử lý, làm bộ đệm, giữ thứ tự theo trạm, cho phép phát lại |
| Spark Structured Streaming | Xử lý luồng: kiểm tra schema, Kalman filter, tạo đặc trưng, dự báo, phát cảnh báo. Các tầng chạy trong một ứng dụng `streaming/pipeline.py` |
| PostgreSQL | Lưu kết quả để dashboard truy vấn |
| Parquet (Bronze / Silver / Gold) | Kho dữ liệu dạng file. Bronze chia partition theo ngày nhận (`ingest_date`); Silver, Gold theo lưu vực (`basin`) |
| Grafana | Dashboard: bản đồ trạm, mực nước thô/lọc/dự báo, cảnh báo, trạng thái cảm biến. Đọc PostgreSQL bằng user **chỉ đọc** `grafana_reader` |

---

## 4. Cấu trúc thư mục

```
bigdata-floodPrediction/
├── docker-compose.yml        # toàn bộ hạ tầng
├── .env                      # mật khẩu, cổng — KHÔNG đưa lên Git
├── .env.example              # mẫu của .env
├── .gitattributes            # .sh luôn LF; ml/artifacts giữ nguyên byte (binary)
├── CONTRACT.md               # hợp đồng giao diện giữa các thành phần
├── README.md
├── requirements.txt          # thư viện Python của dự án (venv trên máy)
├── data/                     # KHÔNG đưa lên Git
│   ├── raw/                  # CSV gốc, stations_clean.csv
│   ├── noisy/v1/             # readings.parquet + ground_truth.parquet (sinh bằng common/noise.py)
│   ├── eda/, reports/        # bảng thống kê EDA, bảng điểm Kalman (TV2)
│   └── lake/                 # Parquet + checkpoint của Spark Streaming
│       ├── bronze/               # bản tin hợp lệ (partition ingest_date)
│       ├── bronze_deadletter/    # bản tin lỗi + lý do
│       ├── silver/               # đã lọc Kalman + cờ lỗi (partition basin)
│       ├── gold/                 # predictions/ (dự báo A, B; partition basin), alerts/ (cảnh báo B)
│       ├── clean/, silver_batch/ # dữ liệu sạch; Kalman dạng batch 2000–2024 (TV2)
│       ├── _sandbox/             # kết quả chạy thử trên topic sandbox (xóa sau khi thử)
│       └── _checkpoints/         # checkpoint của từng truy vấn (bronze_<topic>, silver_<topic>)
├── infra/
│   ├── postgres/init/        # script khởi tạo database (chạy khi volume còn rỗng)
│   │   ├── 01_schema.sql         # tạo 5 bảng, khóa, ràng buộc, chỉ mục
│   │   ├── 02_grafana_reader.sh  # tạo user chỉ đọc cho Grafana
│   │   └── 03_seed_stations.sql  # nạp 50 trạm (sinh từ stations_clean.csv)
│   ├── spark/                # Dockerfile + spark-defaults.conf của image Spark
│   └── grafana/provisioning/ # cấu hình Grafana nạp tự động khi khởi động
│       ├── datasources/          # postgres.yaml: kết nối FloodDB
│       └── dashboards/
│           ├── provider.yaml     # nơi Grafana tìm file dashboard
│           └── json/             # dashboard xuất từ Grafana: 01_flood_monitoring.json, 02_pipeline_health.json (TV2)
├── common/                   # code dùng chung                       (TV1, TV2)
│   ├── noise_config.yaml     # tham số sinh nhiễu (phiên bản, seed, tỷ lệ lỗi)
│   ├── noise.py              # module sinh dữ liệu nhiễu + ground truth
│   ├── kalman.py             # Kalman filter + phát hiện cảm biến hỏng (TV2)
│   ├── kalman_fit.py, kalman_params.json  # ước lượng tham số; tham số 50 trạm (TV2)
│   ├── spark_utils.py        # tiện ích Spark dùng chung (TV2)
│   └── schemas/
│       └── sensor_raw.v1.json  # JSON Schema của bản tin sensor-raw
├── producer/                 # (TV1)
│   ├── producer.py           # phát lại dữ liệu nhiễu vào Kafka
│   └── kafka_smoke_test.py   # thử gửi/nhận Kafka
├── streaming/                # job Spark (batch + Structured Streaming) (TV1, nhúng Kalman của TV2)
│   ├── pipeline.py           # chạy Bronze + Silver + Gold trong một ứng dụng Spark
│   ├── bronze.py             # tầng Bronze: Kafka -> parse, kiểm tra -> Parquet + dead-letter
│   ├── silver.py             # tầng Silver: Parquet Bronze -> Kalman (có trạng thái) -> Parquet + sensor_readings
│   ├── gold.py               # tầng Gold (gọi trong lô Silver): đặc trưng + mô hình -> predictions, flood_alerts
│   ├── tv2_*.py              # job của TV2: làm sạch, ước lượng/chạy Kalman batch, mẫu streaming
│   └── *_test.py             # các job thử (smoke test, Kafka -> PostgreSQL)
├── notebooks/                # EDA, Kalman                           (TV2)
├── docs/                     # hướng dẫn và số liệu báo cáo phần TV2
├── tests/                    # kiểm thử nhanh hàm Kalman (pytest)
└── ml/                       # đặc trưng, huấn luyện, đánh giá, dự báo (TV3)
    ├── config.py, features.py, metrics.py   # cấu hình, đặc trưng, chỉ số
    ├── run_stage1_baselines.py, train_models.py, plot_reports.py
    ├── inference.py              # FloodPredictor, nhúng vào tầng Gold
    ├── test_inference_docker.py  # kiểm thử chấp nhận mô hình trên cụm
    ├── artifacts/                # mô hình đã huấn luyện + thresholds.yaml (có trên Git)
    └── reports/                  # kết quả đánh giá, biểu đồ
```

---

## 5. Kiến thức cần nắm về các thành phần

### 5.1. Docker và Docker Compose

| Khái niệm | Nội dung |
|---|---|
| Container và máy ảo | Container là tiến trình được cô lập, **dùng chung nhân hệ điều hành**, nên nhẹ và khởi động nhanh hơn máy ảo. Trên Windows, Docker Desktop chạy mọi container trong **một** máy ảo Linux nhẹ (WSL 2); RAM và CPU do WSL 2 quản lý (`.wslconfig`) |
| Docker Compose | Mô tả toàn bộ hạ tầng trong một file (`docker-compose.yml`) và khởi động bằng một lệnh. Các dịch vụ nằm chung một **mạng nội bộ** và gọi nhau bằng **tên dịch vụ** (`kafka`, `postgres`) |
| Biến môi trường `.env` | Compose tự đọc `.env` và thay `${TÊN}` trong `docker-compose.yml`. `.env` chỉ chứa dòng `TÊN=GIÁ_TRỊ`; mật khẩu nằm ở đây để không lộ lên Git |
| `up -d` và `restart` | `docker compose up -d` **tạo lại** container khi cấu hình hoặc biến môi trường thay đổi (thấy chữ `Recreated`). `docker compose restart` chỉ khởi động lại container cũ, **không nạp biến môi trường mới** |
| Ánh xạ cổng `"HOST:CONTAINER"` | Vế trái là cổng trên máy, vế phải là cổng bên trong container. Container khác luôn dùng cổng bên phải |
| Healthcheck và `depends_on` | Healthcheck cho Docker biết dịch vụ đã **thực sự sẵn sàng** (không chỉ "đã chạy"); `depends_on: condition: service_healthy` bắt dịch vụ khác chờ đến lúc đó |
| Init container | Container chạy một lần để chuẩn bị (ví dụ `kafka-init` tạo topic) rồi thoát với mã `0`. Lệnh viết idempotent (`--if-not-exists`) nên chạy lại nhiều lần vẫn an toàn |
| Named volume và bind mount | **Named volume** (`pg_data`, `grafana_data`) do Docker quản lý, sống lâu hơn container, dùng cho dữ liệu. **Bind mount** (`./infra/...`) trỏ vào thư mục của dự án, dùng cho file cấu hình/script quản lý bằng Git |
| Giới hạn tài nguyên | `deploy.resources.limits.memory` giới hạn RAM từng container, để một dịch vụ không chiếm hết bộ nhớ của các dịch vụ khác |
| Dockerfile, image, container | **Dockerfile** là công thức tạo image (image nền + thư viện cần cài); **image** là thành phẩm đóng gói, bất biến (`docker compose build`); **container** là image đang chạy (`docker compose up`). `docker-compose.yml` chỉ quyết định *chạy những container nào, nối với nhau ra sao*; muốn thay đổi *bên trong* container (cài thêm thư viện) phải dùng Dockerfile. Một image chạy được thành nhiều container (`spark-master`, `spark-worker`) |
| Quyền của named volume | Khi một named volume **rỗng** được gắn vào thư mục đã có trong image, Docker sao chép cả nội dung lẫn quyền truy cập của thư mục đó. Vì vậy thư mục `/tmp/.ivy2` được tạo sẵn (quyền ghi cho user `spark`) trong Dockerfile |
| Ký tự xuống dòng | Windows dùng CRLF, Linux dùng LF. Script `.sh` có CRLF sẽ lỗi trong container (`$'\r': command not found`). `.gitattributes` (`*.sh text eol=lf`) giữ file `.sh` luôn ở dạng LF trên mọi máy. Mô hình Spark trong `ml/artifacts/` có file kiểm tra `.crc`: Git đổi LF→CRLF là Spark báo `ChecksumException`, nên `.gitattributes` đánh dấu `ml/artifacts/** binary` (giữ nguyên từng byte) |

### 5.2. Kafka

| Khái niệm | Nội dung |
|---|---|
| Vai trò so với database | Kafka là **nhật ký sự kiện có thứ tự**: tiếp nhận tốc độ cao, làm bộ đệm khi lưu lượng tăng đột biến, cho nhiều bên đọc độc lập và cho phép **phát lại**. Database lưu **trạng thái/kết quả** để truy vấn. Hai thành phần bổ sung chứ không thay thế nhau |
| Broker, controller, KRaft | Broker lưu và phân phối bản tin; controller quản lý cụm. Chế độ **KRaft** cho Kafka tự làm controller, không cần ZooKeeper. Cụm của dự án có 1 nút đóng cả hai vai |
| Listener | `INTERNAL` (`kafka:9092`) cho container trong Docker; `EXTERNAL` (`localhost:9094`) cho chương trình trên máy; `CONTROLLER` (9093) dùng nội bộ. Kafka trả về **địa chỉ quảng bá** cho client, nên mỗi phía cần một địa chỉ riêng |
| Topic, partition | Topic chia thành nhiều partition để xử lý song song. Số partition quyết định mức song song tối đa khi đọc |
| Key và thứ tự | Bản tin **cùng key** luôn vào **cùng partition** và giữ thứ tự **trong partition**. Kafka **không** giữ thứ tự giữa các partition. Key = `station_id` để Kalman nhận dữ liệu từng trạm đúng thứ tự |
| Định danh bản tin | Một bản tin được định danh duy nhất bởi (topic, partition, offset); key chỉ là nhãn dùng để chọn partition và có thể lặp lại. Offset là định danh **kỹ thuật**: bản tin gửi lại sẽ có offset mới |
| Producer | `produce()` chỉ đưa bản tin vào hàng đợi và gửi theo lô (batching); `poll()` xử lý các xác nhận đã về; `flush()` chờ mọi bản tin được xác nhận; callback `on_delivery` cho biết bản tin đã tới nơi chưa |
| Cấu hình Producer của dự án | `acks=all`: chỉ coi là thành công khi broker đã ghi xong. `enable.idempotence=true`: khi lỗi mạng khiến Producer gửi lại, Kafka nhận ra và không ghi trùng. `linger.ms=20`: chờ tối đa 20 ms để gom bản tin thành lô |
| Consumer group, offset, lag | Mỗi nhóm tự ghi nhớ **offset** đã đọc tới; khởi động lại thì đọc tiếp từ đó. **Lag** = số bản tin còn chưa đọc; lag tăng liên tục nghĩa là bên xử lý không theo kịp |
| `__consumer_offsets` | Topic nội bộ (mặc định 50 partition) nơi Kafka lưu offset của các nhóm; tạo tự động khi có nhóm đầu tiên |
| Replication | Cụm 1 broker nên replication = 1, không có dự phòng. Cụm thật thường dùng 3 broker, replication 3 |
| Schema | Kafka không kiểm tra nội dung bản tin (chỉ là byte). Schema được thực thi ở hai đầu: Producer kiểm tra trước khi gửi, Spark tách bản tin lỗi vào vùng cách ly |

### 5.3. PostgreSQL

| Khái niệm | Nội dung |
|---|---|
| Script khởi tạo | File `.sql` và `.sh` trong `/docker-entrypoint-initdb.d` tự chạy theo thứ tự tên **chỉ khi database được tạo lần đầu** (volume rỗng). User, mật khẩu, tên database cũng chỉ được tạo lúc đó: đổi `.env` sau này **không** đổi mật khẩu trong database |
| `.sql` và `.sh` | File `.sql` không đọc được biến môi trường; cần mật khẩu từ `.env` thì dùng `.sh` gọi `psql` |
| Kiểu dữ liệu | `TIMESTAMPTZ`: thời điểm tuyệt đối theo UTC. `DOUBLE PRECISION`: số đo gần đúng, nhanh và gọn hơn `NUMERIC` |
| Khóa chính ghép | (`station_id`, `event_time`) là khóa **tự nhiên (nghiệp vụ)**: một trạm, một thời điểm chỉ có một số đo, dù bản tin được gửi hay xử lý lại bao nhiêu lần |
| Khóa ngoại | Chỉ chấp nhận trạm đã có trong `stations`: phải nạp `stations` trước, xóa bảng con trước bảng cha |
| `CHECK` | Chặn giá trị vô lý ngay tại database (mưa âm, xác suất ngoài [0, 1]…) |
| Chỉ mục | Tăng tốc truy vấn nhưng làm chậm việc ghi; chỉ tạo khi có truy vấn thật cần. **Partial index** chỉ chứa một phần dòng (ví dụ các dòng có lỗi) nên rất nhỏ |
| Ghi idempotent | Spark Streaming đảm bảo "ít nhất một lần" nên có thể xử lý lại một lô. Ghi bằng `INSERT ... ON CONFLICT DO NOTHING` để ghi lại bao nhiêu lần kết quả vẫn như một lần |
| Role và quyền | Mỗi thành phần dùng user với **quyền tối thiểu** cần thiết: `floodprediction` (chủ sở hữu, pipeline ghi dữ liệu), `grafana_reader` (chỉ `SELECT`). `ALTER DEFAULT PRIVILEGES` để quyền đọc tự áp dụng cho bảng tạo sau này |
| Xác thực (`pg_hba.conf`) | Kết nối **từ bên trong** container (`docker exec ... psql`) được tin cậy, **không hỏi mật khẩu**. Kết nối **qua mạng** (Spark, Grafana, DBeaver, `psql -h postgres`) bắt buộc đúng mật khẩu. Vì vậy muốn kiểm tra mật khẩu phải thử qua mạng |

### 5.4. Luồng dữ liệu và xử lý

| Khái niệm | Nội dung |
|---|---|
| `event_time` và `sent_at` | `event_time`: thời điểm đo, dùng cho xử lý theo thời gian và watermark. `sent_at`: thời điểm gửi, dùng để đo **độ trễ đầu–cuối** (`ingested_at − sent_at`) |
| Giả lập cảm biến IoT | `river_level_m` được coi là giá trị thật; module `common/noise.py` gắn nhiễu Gauss và các loại lỗi `spike`, `missing`, `dropout`, `stuck`, `drift`, rồi Producer phát lại dữ liệu đã gắn nhiễu |
| Cách sinh nhiễu | Hai bước: (1) **đặt lịch lỗi**: lỗi dài (drift, dropout, stuck) mỗi năm 1 đợt, nằm trọn trong năm; lỗi một ngày (spike, missing) đặt vào ngày trống; các đợt cách nhau ≥ 1 ngày nên mỗi ngày có tối đa một nhãn lỗi; (2) **sinh giá trị**: cộng nhiễu Gauss σ = 5 × (1 − `data_quality_score` của ngày) cho mọi ngày, rồi áp từng loại lỗi. Ngày mất số liệu **giữ dòng**, giá trị `null`. Tham số chi tiết: [CONTRACT.md](CONTRACT.md) mục 6.1 |
| Tái lập dữ liệu | Seed riêng cho mỗi trạm (`[42, chỉ số trạm]`): chạy lại ở bất kỳ máy nào cũng ra đúng một bộ dữ liệu, không phụ thuộc thứ tự xử lý. Vì vậy `data/` không cần đưa lên Git |
| `rainfall_forecast_next` | **Đầu vào** giả lập dự báo mưa ngày mai từ cơ quan khí tượng, **không** phải đầu ra của mô hình. Dataset không có dự báo thời tiết nên dùng lượng mưa thật ngày t+1 (dự báo hoàn hảo, cận trên của kịch bản B) |
| Phát lại (replay) | Producer chỉ phát giai đoạn vận hành 25/12/2021 → 31/12/2024 (tập test cộng 7 ngày làm nóng). Train/validation được xử lý theo lô từ Parquet. Nhịp gửi giữ bằng đồng hồ `time.monotonic()`: đo thời gian gửi một ngày, chỉ ngủ phần còn lại |
| Ground truth | Nhãn lỗi được ghi ra file riêng, **không gửi kèm bản tin**. Bộ lọc làm việc "mù"; ground truth chỉ dùng ở cuối để chấm điểm (RMSE, Precision/Recall), nối với kết quả theo `message_id` |
| Kalman filter | Vừa **làm sạch** (nhiễu, spike, mất gói) vừa **phát hiện bất thường** qua innovation (stuck, drift, dropout). Dùng lượng mưa làm biến điều khiển, nên chỉ gắn nhiễu cho mực nước |
| Bronze / Silver / Gold | Kiến trúc medallion: Bronze = dữ liệu thô; Silver = đã làm sạch, đã lọc; Gold = đã tổng hợp, dự báo, sẵn sàng cho dashboard. Ý nghĩa nghiệp vụ: xem ngay dưới bảng; chi tiết luồng xử lý và so sánh ba tầng: [CONTRACT.md](CONTRACT.md) mục 3.3–3.5 |
| Parquet và partition | Lưu theo cột, nén, giữ schema. `partitionBy("basin")` tạo thư mục con theo lưu vực (`basin=Mekong/`…); lọc theo lưu vực thì Spark chỉ đọc đúng thư mục đó (**partition pruning**) |
| Chọn cột partition | Chọn theo (1) cách dữ liệu **được đọc** (lọc theo cột nào nhiều nhất), (2) số giá trị khác nhau **vừa phải**, (3) cách dữ liệu **được ghi**. Mỗi lô streaming ghi ít nhất một file vào **mỗi** thư mục nó chạm tới: partition theo `station_id` thì mỗi lô 10 giây tạo tới 50 file chỉ vài dòng (**vấn đề file nhỏ**, đọc chậm, tốn tài nguyên). Bronze dùng `ingest_date`: mỗi lô chỉ ghi vào thư mục ngày hiện tại, và Bronze được đọc lại theo thời gian nhận (xử lý lại, kiểm tra, xóa dữ liệu cũ). Silver, Gold dùng `basin` (10 giá trị) cho truy vấn phân tích theo lưu vực |
| Dead-letter | Vùng cách ly bản tin lỗi: giữ **nguyên chuỗi gốc** và **lý do lỗi**, để pipeline không dừng vì một bản tin hỏng và vẫn tra được đã nhận gì. Spark vẫn kiểm tra dù Producer đã kiểm tra, vì Kafka nhận mọi byte (phòng thủ nhiều lớp) |
| Bronze không loại trùng | Bronze ghi lại **mọi** bản tin đã nhận, kể cả bản tin gửi lại hoặc lô xử lý lại sau sự cố. Loại trùng theo (`station_id`, `event_time`) ở Silver, ba lớp: trạng thái Kalman bỏ ngày đã xử lý, bỏ bản trùng trong cùng lô, khóa chính PostgreSQL |
| Silver đọc Bronze | Silver đọc **luồng file** Parquet của Bronze (không đọc lại Kafka): không phải parse, kiểm tra lại; mỗi chu kỳ chỉ lấy file mới. Luồng file bắt buộc có schema khai báo trước (`BRONZE_DDL`), vì cấu trúc truy vấn phải cố định từ lúc khởi động, khi thư mục Bronze có thể còn rỗng |
| Kalman trong luồng | Bộ lọc cần kết quả của ngày trước, nên Silver dùng `applyInPandasWithState`: gom bản tin theo trạm, gọi hàm Kalman với **trạng thái** của lô trước (lưu trong checkpoint) rồi cập nhật trạng thái mới |
| Trạng thái | Bộ nhớ mang từ lô này sang lô sau, riêng cho từng trạm: `x`, `P` của Kalman, ngày cuối đã lọc (`last_event_ms`, chống trùng), các bộ đếm của bộ phát hiện lỗi (`flat_run`, `null_run`, `ewma`, `bias_m`…). Spark lưu trong **state store** ở checkpoint Silver. Thiếu trạng thái thì mỗi lô bắt đầu lại từ đầu: lọc sai ngày đầu lô, không bao giờ phát hiện được drift (cần ~3 tuần) |
| Gold trong lô Silver | Gold không cần Spark giữ trạng thái: lịch sử 6 ngày đã nằm trong `sensor_readings`, mô hình có tham số cố định. Vì vậy Gold là một hàm gọi trong `foreachBatch` của Silver, không phải truy vấn thứ ba (không chờ thêm chu kỳ, không liệt kê thêm file) |
| Lịch sử cho đặc trưng | Mỗi lô chỉ chứa vài ngày mới nhất; các ngày trước nằm ở lô cũ. Gold đọc lại từ `sensor_readings` theo **khoảng `event_time`** (ngày sớm nhất của lô − 6 ngày → ngày muộn nhất), vì mỗi lô thường có đủ 50 trạm nên lọc theo trạm không thu hẹp được. Chỉ dự báo dòng mới có đủ 6 ngày liền trước |
| Bài toán và kịch bản | **Hai bài toán** (dự báo *cái gì*): hồi quy → `level_pred` (mực nước ngày t+1); phân loại → `flood_prob` (xác suất ngập ngày t+1). **Hai kịch bản** (mô hình được biết *thông tin gì*): A chỉ có dữ liệu đến ngày t; B có thêm `rainfall_forecast_next` (mưa ngày t+1). Ghép lại thành **4 mô hình** trong `ml/artifacts/models/`. Ngập trong dữ liệu gần như do mưa lớn cùng ngày quyết định, nên A chỉ học được mùa (xác suất cao cả mùa lũ, không bắt được đỉnh lũ), còn B chỉ ra đúng từng ngày ngập. Cảnh báo chỉ lấy từ B; A dùng để đối chứng. Kết quả của B là **cận trên** vì dự báo mưa trong dữ liệu là hoàn hảo |
| Giá trị thật và giá trị dự báo | **Thật** (đo): `rainfall_mm`, `level_raw` (đã gắn nhiễu), `level_filtered` (sau Kalman) trong `sensor_readings`. **Dự báo** (mô hình): `level_pred`, `flood_prob` trong `predictions`, `event_time` = ngày được dự báo, tính từ dữ liệu của ngày trước đó. Dashboard ghép hai loại theo `event_time`: tại ngày X là mưa thật của X cạnh xác suất ngập của X đã dự báo từ ngày X − 1 |

**Ý nghĩa nghiệp vụ của từng tầng:**

- **Bronze, sổ nhật ký tiếp nhận:** làm bằng chứng dữ liệu đã đến, giúp tra cứu thiết bị gửi sai, và cho phép tính lại Silver/Gold khi đổi thuật toán mà không cần cảm biến gửi lại.
- **Silver, số liệu đáng tin:** mực nước đã loại nhiễu, cảm biến hỏng được đánh dấu để giám sát và bảo trì. Đây là đầu vào chuẩn cho dự báo, dashboard và việc đánh giá Kalman.
- **Gold, thông tin ra quyết định:** dự báo và cảnh báo sớm cho đơn vị phòng chống lũ, dữ liệu cho dashboard, và dữ liệu để đánh giá hoặc huấn luyện lại mô hình.

**Nguyên tắc chung:**

- mỗi tầng chỉ dựa vào tầng ngay trước;
- mỗi tầng tính lại được từ tầng trước khi logic thay đổi;
- ghi vào PostgreSQL luôn idempotent;
- ground truth nằm ngoài luồng xử lý.

### 5.5. Spark

| Khái niệm | Nội dung |
|---|---|
| Spark và Kafka | Hai hệ thống **độc lập**: Kafka truyền và lưu bản tin, Spark **tính toán**. Spark đọc Kafka như một client (qua connector `spark-sql-kafka`), ngang hàng với đọc CSV, Parquet hay PostgreSQL |
| Driver, master, worker, executor | **Driver** chạy code của bạn, lập kế hoạch và chia task; **master** quản lý tài nguyên của cụm; **worker** cung cấp CPU/RAM; **executor** (do worker khởi động) là tiến trình thực sự xử lý dữ liệu |
| Lazy evaluation | Transformation (`filter`, `withColumn`, `groupBy`…) chỉ ghi lại kế hoạch; chỉ **action** (`count`, `show`, `write`…) mới khiến cụm chạy. Mỗi action tính lại từ đầu nếu không `persist()`/`cache()` |
| Partition và task | **Số task của một stage = số partition** của dữ liệu ở stage đó. **Số task chạy cùng lúc = tổng số nhân** của các executor; task nhiều hơn thì chạy thành nhiều lượt. Đọc topic Kafka: mỗi partition Kafka thành một task |
| Shuffle và stage | `groupBy`, `join`, `orderBy` cần dồn dữ liệu cùng khóa về một chỗ (**shuffle**); mỗi lần shuffle chia job thành một stage mới. Mặc định kết quả shuffle chia thành 200 partition (`spark.sql.shuffle.partitions`) |
| Gom sơ bộ (partial aggregation) | Trước khi shuffle, mỗi task tự gom nhóm phần dữ liệu của mình (ví dụ mang theo cặp count/sum để tính trung bình), nên lượng dữ liệu phải chuyển giảm rất nhiều |
| AQE | *Adaptive Query Execution* (bật mặc định ở Spark 3.5): sau mỗi stage, Spark nhìn kích thước thực tế và tự gộp các partition nhỏ (ví dụ 200 → 1), tránh tạo nhiều task và file rỗng |
| Thư mục dùng chung | Mỗi executor tự ghi phần dữ liệu của mình, nên master và worker phải thấy cùng một thư mục, cùng đường dẫn (`/opt/app/data`). Cụm thật dùng HDFS hoặc S3 cho vai trò này |
| Cấp phát tài nguyên | Ở chế độ standalone, mỗi ứng dụng mặc định **chiếm hết số nhân còn trống** (2 nhân) và giữ đến khi kết thúc; ứng dụng sau phải chờ. Dự án chạy **một ứng dụng tại một thời điểm**; cần song song thì ghi đè `--conf spark.cores.max=1` |
| Structured Streaming | `readStream` đọc liên tục; dữ liệu mới được gom thành **micro-batch** theo `trigger` (ví dụ 5 giây). `foreachBatch` giao mỗi micro-batch cho một hàm như DataFrame thường, nên dùng được mọi lệnh ghi batch |
| Checkpoint | Thư mục lưu offset đã xử lý của job streaming. Khởi động lại thì đọc tiếp, không lặp; `startingOffsets` chỉ có tác dụng ở lần chạy đầu tiên (khi chưa có checkpoint). Spark không lưu offset vào consumer group của Kafka |
| Checkpoint và Kafka bị làm mới | Checkpoint nằm trong `data/lake/` (bind mount) nên **không mất** khi `docker compose down`, trong khi Kafka mất hết bản tin và đếm offset lại từ 0. Job đọc tiếp từ offset cũ nên **bỏ qua** bản tin mới: phải xóa checkpoint. `failOnDataLoss=false` chỉ giúp job không dừng vì offset không còn |
| Một checkpoint, một job | Hai job cùng một checkpoint sẽ ghi đè offset của nhau, nên Spark chặn: `Multiple streaming queries are concurrently using ...` |
| `maxOffsetsPerTrigger` | Giới hạn số bản tin mỗi lô (dự án: 10.000), để lô đầu tiên khi có nhiều bản tin tồn đọng không quá lớn |
| Exactly-once | Checkpoint **cộng với** ghi idempotent (khóa chính + `ON CONFLICT DO NOTHING`) mới bảo đảm mỗi bản tin được ghi đúng một lần, kể cả khi xử lý lại |
| Truy vấn có trạng thái | `applyInPandasWithState` giữ trạng thái theo khóa (trạm) trong **state store** nằm ở checkpoint. Số partition của state store = `spark.sql.shuffle.partitions` ở lần chạy đầu và bị khóa trong checkpoint; dự án đặt 10 (`--conf`) thay vì 200 mặc định |
| Nhiều truy vấn, một ứng dụng | Một SparkSession chạy được nhiều truy vấn streaming, mỗi truy vấn một checkpoint; `spark.streams.awaitAnyTermination()` dừng cả ứng dụng khi một truy vấn lỗi. Dự án gộp Bronze + Silver vào `pipeline.py` để chỉ có một driver |
| Luồng đọc file và file nhỏ | Mỗi chu kỳ, luồng file **liệt kê toàn bộ** thư mục nguồn để tìm file mới; càng nhiều file nhỏ thì liệt kê càng chậm (cảnh báo `FileStreamSource: Listed N file(s) in ... ms`, chậm hơn nữa trên bind mount của Docker Desktop). Bronze gộp mỗi lô thành 1 file bằng `coalesce(1)` (gộp partition, không shuffle) |
| `foreachBatch` và ranh giới trạng thái | `foreachBatch` là một loại đích ghi: mỗi micro-batch, Spark gọi hàm của bạn với lô dưới dạng **DataFrame tĩnh** và `batch_id`. Phép xử lý **trước** `foreachBatch` là streaming (Spark quản lý offset, file đã đọc, trạng thái); phép xử lý **trong** `foreachBatch` là batch trên đúng lô đó. Pipeline có 2 `foreachBatch`: Bronze (parse, ghi) và Silver (ghi Silver, rồi gọi Gold) |
| Trigger và lô chậm | Khi một lô xử lý lâu hơn chu kỳ trigger (cảnh báo `Current batch is falling behind`), Spark không chạy bù từng lô mà bắt đầu lô kế tiếp ngay, gom mọi dữ liệu mới tích lại: ít lô hơn, mỗi lô lớn hơn, độ trễ tăng, không mất dữ liệu |
| Suy luận nhẹ hơn huấn luyện | Huấn luyện Random Forest/GBT phải duyệt toàn bộ ~450 nghìn dòng nhiều lần, nên không chạy được trong container 1,5 GB. Tầng Gold chỉ **nạp** `PipelineModel` đã huấn luyện và `transform()` vài trăm dòng mỗi lô, phần tính toán chạy trên executor của worker. Cảnh báo `Broadcasting large task binary` là do mô hình cây đi kèm mỗi task, không phải lỗi |
| Ghi PostgreSQL từ executor | Spark JDBC không hỗ trợ `ON CONFLICT`, nên Silver dùng `foreachPartition` + `psycopg2.extras.execute_values`: mỗi partition mở một kết nối, ghi theo lô, song song trên executor |
| Một ứng dụng, một SparkSession | Mỗi lần `spark-submit` là một ứng dụng riêng với **một** SparkSession. Gọi `getOrCreate()` lần hai trả về session đã có: cấu hình tĩnh (`master`, `spark.driver.memory`) bị bỏ qua, nhưng cấu hình `spark.sql.*` vẫn ghi đè. Vì vậy module thư viện không tự tạo session, và code chạy trên cụm không đặt cấu hình riêng |
| `spark.driver.memory` | Chỉ có tác dụng khi đặt **trước** lúc JVM khởi động: qua `spark-submit --driver-memory` hoặc khi chạy `python` trực tiếp. Đặt trong code của job chạy bằng `spark-submit` thì vô tác dụng (driver giữ mặc định 1 GB) |
| Huấn luyện offline, dự báo online | Mô hình được huấn luyện một lần trên dữ liệu lịch sử (batch, có thể chạy local trên máy đủ RAM), lưu thành `PipelineModel`; job streaming chỉ **nạp** mô hình và gọi `transform()` trên cụm. Muốn học thêm dữ liệu mới thì huấn luyện lại định kỳ từ tầng Silver rồi khởi động lại job để nạp mô hình mới |
| Báo cáo tiến độ streaming | Mỗi micro-batch có `numInputRows`, `inputRowsPerSecond`, `processedRowsPerSecond`, `durationMs` (`addBatch`, `commitOffsets`…): nguồn số liệu thông lượng và độ trễ. Xử lý nhanh hơn tốc độ dữ liệu đến thì hệ thống theo kịp |

### 5.6. Grafana

| Khái niệm | Nội dung |
|---|---|
| Vai trò | Công cụ **trực quan hóa**: không lưu dữ liệu của dự án, mà **truy vấn trực tiếp** PostgreSQL mỗi lần vẽ biểu đồ |
| Datasource | Một kết nối tới nguồn dữ liệu (địa chỉ, user, mật khẩu). Dự án có một datasource `FloodDB` (uid `flood-postgres`), đăng nhập bằng `grafana_reader` |
| `access: proxy` | Máy chủ Grafana (trong Docker) truy vấn database, không phải trình duyệt. Vì vậy địa chỉ là `postgres:5432` (địa chỉ trong Docker) |
| Dashboard và panel | Dashboard là một trang gồm nhiều panel, dùng chung **khoảng thời gian** (góc trên phải). Mỗi panel = **một câu SQL** + **một kiểu hiển thị** (Time series, Table, Stat, Geomap…) |
| Cột `time` | Panel dạng chuỗi thời gian cần một cột tên `time` (`event_time AS "time"`), dữ liệu sắp xếp theo thời gian. Các cột số còn lại thành các đường trên biểu đồ |
| `$__timeFilter(cột)` | Macro Grafana tự thay bằng điều kiện lọc theo khoảng thời gian đang chọn; đổi khoảng thời gian thì mọi panel tự truy vấn lại |
| Provisioning | Datasource và dashboard được khai báo bằng **file** trong `infra/grafana/provisioning/`, Grafana đọc mỗi khi khởi động. Nhờ đó cấu hình nằm trong Git và mọi người dựng ra giống hệt nhau. Biến `${...}` trong file được thay bằng biến môi trường của container |
| Database nội bộ của Grafana | Grafana lưu user, cài đặt, dashboard tạo trên giao diện trong SQLite ở volume `grafana_data`. Tài khoản admin (`GF_SECURITY_ADMIN_*`) **chỉ được đặt ở lần khởi động đầu** của volume này |
| `editable: false` | Datasource provisioning không sửa được trên giao diện; muốn đổi thì sửa file, để file luôn là **nguồn sự thật duy nhất** |
| Quyền tối thiểu | Dashboard chỉ cần đọc, nên Grafana dùng `grafana_reader` (chỉ `SELECT`). Lỡ viết câu lệnh sửa/xóa trong panel, hay thông tin đăng nhập của Grafana bị lộ, dữ liệu vẫn an toàn |

---

## 6. Cài đặt và khởi chạy

### 6.1. Yêu cầu phần mềm và kiểm tra phiên bản

| Phần mềm | Yêu cầu | Lệnh kiểm tra (PowerShell) |
|---|---|---|
| WSL 2 | Đã bật | `wsl --version` |
| Docker Desktop | Backend WSL 2, có `docker compose` v2 | `docker --version`<br>`docker compose version` |
| RAM cho Docker | Tối thiểu **6–8 GB** | `(docker info --format "{{.MemTotal}}") / 1GB` |
| CPU cho Docker | Mặc định dùng toàn bộ nhân | `docker info --format "{{.NCPU}}"` |
| Git | Bất kỳ | `git --version` |
| Python | **3.11** (bộ cài Windows cuối cùng: 3.11.9; PySpark 3.5 chưa hỗ trợ bản mới hơn) | `py --list` |

Nếu RAM cấp cho Docker thấp hơn 6 GB, tạo file `%USERPROFILE%\.wslconfig`:

```ini
[wsl2]
memory=8GB
```

rồi chạy `wsl --shutdown` và mở lại Docker Desktop.

Nên đặt dự án trên **ổ C:**: Docker Desktop đôi khi không gắn được thư mục ở ổ khác (xem mục 10).

### 6.2. Chuẩn bị dự án (làm một lần)

**1. Lấy mã nguồn và dữ liệu**

```powershell
git clone <đường-dẫn-repo>
cd bigdata-floodPrediction
```

Đặt file `station_daily_data_full.csv` vào `data/raw/`.

**2. Tạo file `.env`**

```powershell
Copy-Item .env.example .env
docker run --rm apache/kafka:3.9.0 /opt/kafka/bin/kafka-storage.sh random-uuid
```

Mở `.env` và điền:

| Biến | Giá trị |
|---|---|
| `KAFKA_CLUSTER_ID` | Chuỗi vừa sinh ở lệnh trên |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Tài khoản chủ của database |
| `POSTGRES_HOST_PORT` | Cổng PostgreSQL mở ra máy; đổi nếu cổng mặc định đã bị chiếm (`netstat -ano \| findstr :5433`) |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | Tài khoản đăng nhập giao diện Grafana |
| `GRAFANA_DB_PASSWORD` | Mật khẩu của user chỉ đọc `grafana_reader` |

Quy tắc cho mật khẩu và `.env`: **chỉ dùng chữ và số** (không `$`, `'`, `"`, `#`, khoảng trắng), không đặt trong ngoặc kép, không có khoảng trắng quanh dấu `=`. Ghi chú đặt trên dòng riêng, bắt đầu bằng `#`.

**3. Tạo môi trường Python**

```powershell
py -3.11 -m venv venv
.\venv\Scripts\Activate.ps1
python --version            # phải là 3.11.x
pip install -r requirements.txt
```

`requirements.txt` gồm `confluent-kafka` (Producer), `pandas`, `pyarrow` (đọc Parquet, cùng phiên bản với image Spark) và `jsonschema` (kiểm tra bản tin). Kiểm tra: `python -c "import pandas, pyarrow, jsonschema, confluent_kafka; print('ok')"`.

Nếu PowerShell chặn chạy script: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`. Trong VS Code: `Ctrl+Shift+P` → **Python: Select Interpreter** → chọn `venv\Scripts\python.exe`.

Thư mục `venv\Scripts\` có nhiều file kích hoạt cho từng loại terminal: `Activate.ps1` (PowerShell), `activate.bat` (Command Prompt), `activate` (Git Bash). Kích hoạt chỉ đưa `venv\Scripts` lên đầu `PATH` và thêm `(venv)` vào dấu nhắc; có thể dùng venv mà không kích hoạt bằng cách gọi thẳng `.\venv\Scripts\python.exe`.

### 6.3. Hạ tầng được xây dựng

Toàn bộ hạ tầng chạy trong Docker, mô tả trong `docker-compose.yml`:

| Container | Image | Bản chất | Lưu trữ |
|---|---|---|---|
| `kafka` | `apache/kafka:3.9.0` | Cụm Kafka **1 nút**, chế độ KRaft (vừa broker vừa controller); 3 listener; tắt tự tạo topic; heap giới hạn 512 MB | Không có volume: dữ liệu mất khi xóa container (có thể phát lại từ CSV) |
| `kafka-init` | `apache/kafka:3.9.0` | Init container: chờ Kafka healthy, tạo 3 topic rồi tự thoát | — |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | Giao diện web quản trị Kafka; RAM giới hạn 512 MB | — |
| `postgres` | `postgres:16` | Database kết quả, múi giờ UTC; ở lần khởi tạo đầu tự chạy `01_schema.sql` (5 bảng), `02_grafana_reader.sh` (user chỉ đọc) và `03_seed_stations.sql` (50 trạm); RAM giới hạn 512 MB | Named volume `pg_data`: dữ liệu giữ lại khi tắt hệ thống |
| `spark-master` | `floodprediction/spark:3.5.3` (build từ `infra/spark/Dockerfile`) | Master của cụm Spark standalone; đồng thời là nơi chạy **driver** khi `spark-submit`; nhận biến `POSTGRES_*`; RAM giới hạn 1,5 GB | Bind mount `streaming/`, `common/`, `data/`, `ml/`; named volume `spark_ivy` (lưu đệm connector) |
| `spark-worker` | `floodprediction/spark:3.5.3` | Worker đăng ký với `spark://spark-master:7077`, cung cấp **2 nhân, 2 GB** cho executor; RAM container giới hạn 2,5 GB | Bind mount `streaming/`, `common/`, `data/`, `ml/` (cùng đường dẫn với master) |
| `grafana` | `grafana/grafana:11.3.0` | Dashboard; chờ PostgreSQL healthy; nạp datasource `FloodDB` và dashboard từ `infra/grafana/provisioning/`; RAM giới hạn 256 MB | Named volume `grafana_data` (database nội bộ của Grafana); bind mount thư mục provisioning (chỉ đọc) |

**Topic Kafka do `kafka-init` tạo**

| Topic | Key | Partition | Dùng cho |
|---|---|---|---|
| `sensor-raw` | `station_id` | 5 | Bản tin cảm biến. **Không gửi dữ liệu thử vào đây** |
| `flood-alerts` | `station_id` | 1 | Cảnh báo ngập |
| `sandbox` | tùy ý | 5 | Thử nghiệm |

**Bảng và user PostgreSQL**

- Bảng: `stations`, `sensor_readings`, `predictions`, `flood_alerts`, `pipeline_metrics`. Chi tiết cột, khóa, ràng buộc và chỉ mục: [CONTRACT.md](CONTRACT.md) mục 8.
- User: `floodprediction` (chủ sở hữu, theo `.env`) và `grafana_reader` (chỉ đọc).

**Image Spark riêng** (`infra/spark/Dockerfile`): lấy image chính thức làm nền, cài thêm `numpy`, `pandas`, `pyarrow` (bắt buộc cho `applyInPandas` của Kalman), `psycopg2-binary` (ghi `ON CONFLICT` vào PostgreSQL), `pyyaml`; chép `spark-defaults.conf` vào image. Chi tiết phiên bản và cấu hình mặc định: [CONTRACT.md](CONTRACT.md) mục 2.1, 2.4.

### 6.4. Khởi động hạ tầng lần đầu

**Bước 1: kiểm tra cấu hình** (không khởi động gì, chỉ đọc file và thay biến từ `.env`):

```powershell
docker compose config
```

Lệnh này in cả mật khẩu ra màn hình: **không dán kết quả lên nhóm chat hay vào báo cáo**.

**Bước 2: build image Spark và khởi động**

```powershell
docker compose build
docker compose up -d
```

`build` chỉ cần chạy lần đầu và mỗi khi sửa `infra/spark/Dockerfile` hoặc `spark-defaults.conf`; lần đầu mất vài phút.

Thứ tự Docker Compose thực hiện:

1. Tạo mạng nội bộ `floodprediction-bigdata_default` và các volume `pg_data`, `spark_ivy`, `grafana_data` (nếu chưa có).
2. Khởi động `kafka` và `postgres`; mỗi dịch vụ tự kiểm tra sức khỏe (healthcheck).
3. Nếu volume `pg_data` còn rỗng: `postgres` chạy `01_schema.sql`, `02_grafana_reader.sh` rồi `03_seed_stations.sql`.
4. Khi `kafka` **healthy**: khởi động `kafka-ui` và chạy `kafka-init` để tạo topic.
5. Khi `postgres` **healthy**: khởi động `grafana`, nạp datasource và dashboard từ thư mục provisioning.
6. Khởi động `spark-master`, rồi `spark-worker` đăng ký với master.

**Bước 3: kiểm tra trạng thái**

```powershell
docker compose ps -a
```

| Container | Trạng thái đúng |
|---|---|
| `kafka` | `Up ... (healthy)` |
| `kafka-init` | `Exited (0)`: đã tạo topic xong và tự thoát |
| `kafka-ui` | `Up` |
| `postgres` | `Up ... (healthy)` |
| `spark-master` | `Up` |
| `spark-worker` | `Up` |
| `grafana` | `Up` |

**Bước 4: kiểm tra từng thành phần**

Kafka:

```powershell
# Danh sách topic phải có flood-alerts, sandbox, sensor-raw
docker compose logs kafka-init

# Gửi/nhận thử từ máy (cổng EXTERNAL, topic sandbox)
python producer\kafka_smoke_test.py
```

Kafka UI: http://localhost:8085.

PostgreSQL:

```powershell
# Phải có 5 bảng
docker exec -it postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB> -c "\dt"

# Bảng stations phải có 50 trạm (câu SQL đưa qua đường ống, xem mục 9)
"SELECT count(*) FROM stations;" | docker exec -i postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'

# User grafana_reader đăng nhập được QUA MẠNG bằng mật khẩu trong .env (phải in ra 1 dòng, không báo lỗi xác thực)
"SELECT 1;" | docker exec -i postgres sh -c 'PGPASSWORD=$GRAFANA_DB_PASSWORD psql -h postgres -U grafana_reader -d $POSTGRES_DB'
```

Spark:

```powershell
# Phiên bản và thư viện bên trong image
docker exec spark-master /opt/spark/bin/spark-submit --version
docker exec spark-master python3 -c "import numpy, pandas, pyarrow, psycopg2, yaml; print('ok')"

# Chạy job thử trên cụm
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/spark_smoke_test.py
```

Spark UI: http://localhost:8080, phải có **Alive Workers: 1**, *Cores 2, Memory 2.0 GiB*. Lần đầu chạy job có đọc Kafka hoặc ghi PostgreSQL, Spark tải connector từ Internet (khoảng một phút); các lần sau dùng bộ nhớ đệm.

Grafana:

1. Mở http://localhost:3000, đăng nhập bằng `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`.
2. **☰ → Connections → Data sources → FloodDB** → kéo xuống cuối → **Test**: phải hiện **"Database Connection OK"**.
3. **☰ → Dashboards**: thư mục **Flood Prediction** chứa các dashboard nạp từ `provisioning/dashboards/json/`.

### 6.5. Khởi động và tắt hằng ngày

| Việc | Lệnh | Ghi chú |
|---|---|---|
| Bật hệ thống | `docker compose up -d` | Không cần `build` nếu image Spark không đổi |
| Xem trạng thái | `docker compose ps -a` | |
| Tắt hệ thống | `docker compose down` | Dữ liệu Kafka mất (kể cả offset consumer group); PostgreSQL, Grafana, bộ đệm connector giữ lại |
| Sau khi bật lại | Gửi lại dữ liệu vào Kafka trước khi thử các job đọc Kafka | `kafka-init` tạo lại topic **rỗng** |

### 6.6. Áp dụng thay đổi cấu hình

| Bạn vừa sửa | Lệnh cần chạy |
|---|---|
| `.env` hoặc `environment` trong `docker-compose.yml` | `docker compose up -d` (phải thấy `Recreated`; `restart` **không** nạp biến mới) |
| `infra/spark/Dockerfile`, `spark-defaults.conf` | `docker compose build` rồi `docker compose up -d` |
| File trong `infra/grafana/provisioning/` | `docker compose restart grafana` |
| `infra/postgres/init/*` trên database **đã có** | Chạy tay: `docker exec postgres bash /docker-entrypoint-initdb.d/<file>.sh` (hoặc `psql -f` cho file `.sql`). Script chỉ tự chạy khi volume rỗng |
| `POSTGRES_PASSWORD` trên database đã có | Đồng bộ trong `psql`: `ALTER ROLE <POSTGRES_USER> WITH PASSWORD '...';` |
| `GRAFANA_DB_PASSWORD` | `docker compose up -d`, chạy lại `02_grafana_reader.sh` (script tự cập nhật mật khẩu), rồi `docker compose restart grafana` |

### 6.7. Làm lại từ đầu (mức độ xóa)

| Muốn làm lại | Lệnh | Mất gì |
|---|---|---|
| Chỉ Kafka | `docker compose down` rồi `up -d` | Bản tin và offset Kafka |
| Chỉ Grafana | `docker compose rm -sf grafana`, `docker volume rm floodprediction-bigdata_grafana_data`, `docker compose up -d grafana` | Dashboard tạo trên giao diện chưa xuất JSON, tài khoản Grafana |
| Chỉ bộ đệm connector Spark | `docker compose down`, `docker volume rm floodprediction-bigdata_spark_ivy`, `docker compose up -d` | Phải tải lại connector |
| **Toàn bộ** | `docker compose down -v` rồi `up -d` | **Mọi dữ liệu PostgreSQL**, Grafana, bộ đệm. Chỉ dùng khi chưa có dữ liệu cần giữ |

---

## 7. Hướng dẫn sử dụng hạ tầng cho thành viên

### 7.1. Cho mọi thành viên

- Bật/tắt hệ thống theo mục 6.5. Trước khi dùng, kiểm tra `docker compose ps -a`.
- **Code chạy trên máy** (Producer, notebook, script thử): dùng venv Python 3.11, kết nối bằng địa chỉ "từ máy" ở mục 8 (`localhost:9094`, `localhost:<POSTGRES_HOST_PORT>`).
- **Job Spark**: luôn chạy trong container (`docker exec spark-master ... spark-submit`), đường dẫn bên trong container (`/opt/app/...`), kết nối bằng địa chỉ "trong Docker" (`kafka:9092`, `postgres:5432`).
- **Xem dữ liệu**:
  - Kafka: Kafka UI http://localhost:8085.
  - PostgreSQL: `psql` (mục 9) hoặc công cụ giao diện như **DBeaver** (Host `localhost`, Port `POSTGRES_HOST_PORT`, Database/User/Password theo `.env`). DBeaver vẽ được sơ đồ quan hệ giữa các bảng (chuột phải `public` → *View Diagram*).
  - Spark: http://localhost:8080 (cụm), http://localhost:4040 (job đang chạy).
- **Thử nghiệm Kafka**: chỉ dùng topic `sandbox`.
- Trước khi chạy job Spark mới, xem http://localhost:8080: cụm chỉ chạy **một ứng dụng tại một thời điểm**.
- **Sinh dữ liệu nhiễu** (mỗi người tự chạy một lần sau khi đặt CSV gốc vào `data/raw/`; kết quả giống hệt nhau nhờ seed cố định):

  ```powershell
  docker exec spark-master python3 /opt/app/common/noise.py
  ```

  Kết quả: `data/noisy/v1/readings.parquet` và `ground_truth.parquet`, kèm báo cáo tỷ lệ lỗi (khoảng 11,7% ngày bất thường) và 3 phép kiểm tra phải ra `True`/hợp lệ. Xem thử một trạm, không ghi file: thêm `--station ASIA_0001`.

### 7.2. Cho người làm dashboard (TV2)

**Quy trình làm dashboard:**

1. Đăng nhập Grafana, **☰ → Dashboards → New → New dashboard → Add visualization**, chọn datasource **FloodDB**.
2. Ở khung truy vấn, chuyển nút **Builder / Code** sang **Code**, viết SQL, bấm **Run query**.
3. Chọn kiểu hiển thị ở cột phải (Time series, Table, Stat, Geomap…), đặt **Title**.
4. **Save dashboard**.
5. **Xuất ra file để lưu vào Git:** mở dashboard → **Share / Export → Export as JSON → Download**. Lưu file vào `infra/grafana/provisioning/dashboards/json/<tên>.json`, rồi commit.
6. Kiểm tra: `docker compose restart grafana`, dashboard xuất hiện trong thư mục **Flood Prediction**.

Dashboard chỉ lưu trên giao diện sẽ **mất** khi xóa volume `grafana_data` và **không có** trên máy người khác. Luôn xuất JSON.

**Mẫu câu SQL cho panel chuỗi thời gian:**

```sql
SELECT event_time AS "time",
       level_raw      AS "Mực nước đo",
       level_filtered AS "Mực nước đã lọc"
FROM sensor_readings
WHERE station_id = 'ASIA_0009'
  AND $__timeFilter(event_time)
ORDER BY event_time;
```

**Lưu ý:**

- Dữ liệu thật có `event_time` từ **2000 đến 2024**. Khoảng thời gian mặc định "Last 6 hours / Last 30 days" sẽ **không thấy gì**: chọn khoảng tuyệt đối (ví dụ 2022-01-01 → 2024-12-31).
- `FloodDB` dùng user **chỉ đọc**: panel chỉ dùng `SELECT`.
- Dùng **biến dashboard** (Dashboard settings → Variables, kiểu *Query*: `SELECT station_id FROM stations ORDER BY 1`) để chọn trạm thay vì viết cứng mã trạm trong SQL.

**Đánh giá Kalman với ground truth** (`data/noisy/v1/ground_truth.parquet`):

- Độ sạch sau lọc: so `level_filtered` với `level_true` (RMSE), trước lọc là so `level_noisy` với `level_true`.
- Phát hiện lỗi: so `fault_flag` với `fault_type` (Precision/Recall **theo từng loại lỗi**) và theo `fault_id` (bắt được bao nhiêu **đợt** lỗi).
- Tham số Kalman (R, Q, ngưỡng) ước lượng từ dữ liệu train; **không** điền thẳng các giá trị trong `noise_config.yaml` vào bộ lọc, vì ngoài thực tế không ai biết trước đặc tính nhiễu.

**Hai dashboard có sẵn** (TV2, nạp tự động qua provisioning vào thư mục **Flood Prediction**, đọc PostgreSQL bằng datasource `FloodDB` / user `grafana_reader`). Sau khi pull: `docker compose restart grafana`, mở http://localhost:3000 → **Dashboards → Flood Prediction**.

| Dashboard | Khoảng thời gian | Nội dung |
|---|---|---|
| `01_flood_monitoring.json`: **Flood Monitoring & Early Warning** | Mặc định 01/06 → 31/12/2024 (UTC), lọc theo **`event_time`** (ngày trong dữ liệu) | Biến lọc `$basin` (lưu vực), `$station_id` (trạm theo lưu vực), `$scenario` (`B` / `A`). 4 chỉ số: số trạm, số cảnh báo, số bản ghi cảm biến lỗi (`fault_flag = 1`), xác suất ngập cao nhất của trạm đang chọn. Bản đồ 50 trạm (màu theo xác suất ngập tối đa); bảng cảnh báo ngập sớm (`flood_alerts`); mực nước thô (`level_raw`) / đã lọc Kalman (`level_filtered`) / dự báo ML (`level_pred`); lượng mưa và xác suất ngập; innovation Kalman và điểm phát hiện lỗi; nhật ký cảm biến bất thường kèm `fault_reason` |
| `02_pipeline_health.json`: **Streaming Pipeline Health & Metrics** | `Last 1 hour`, tự làm mới 5 giây, lọc theo **giờ thật** (`measured_at`, `ingested_at`) | 4 chỉ số: tổng bản ghi `sensor_readings`, `predictions`, `flood_alerts`, độ trễ đầu–cuối trung bình (`ingested_at − sent_at`). Thông lượng (`throughput_rps`) và độ trễ (`latency_ms`) theo tầng `bronze` / `silver` / `gold`; bảng 50 micro-batch gần nhất của `pipeline_metrics` |

**Lưu ý khi đọc dashboard:**

- Dashboard 01 lọc theo ngày trong dữ liệu (2022–2024), không theo giờ thật. Khi pipeline đang chạy dở, cửa sổ mặc định (06–12/2024) có thể chưa có dữ liệu: chọn **2022-01-01 → 2025-01-01** để thấy mọi thứ đã xử lý.
- `$scenario = A` thì ô và bảng cảnh báo luôn là 0: `flood_alerts` chỉ chứa kịch bản B (CONTRACT mục 4.1). Các panel mực nước và xác suất vẫn hiện dự báo của A để so sánh.
- "Xác suất ngập cao nhất" là giá trị `flood_prob` lớn nhất của trạm trong khoảng thời gian: mức mô hình tin sẽ ngập, **không** phải tỷ lệ đoán đúng. Độ chính xác (Precision/Recall) tính bằng script ở mục 7.6, bước E.
- Bản đồ đếm `alert_days` theo `flood_prob >= 0.9` (viết cứng), có thể lệch nhẹ so với ngưỡng thật trong `thresholds.yaml`; số cảnh báo chính thức là bảng `flood_alerts`.
- Ở dashboard 02, `latency_ms` là độ trễ **từ lúc Producer gửi** tới lúc tầng đó ghi xong (đầu–cuối), không phải thời gian xử lý của riêng lô.

### 7.3. Cho người làm mô hình (TV3) và kiểm thử module `ml/`

**Nguyên tắc:** huấn luyện **offline** trên máy cá nhân, dự báo **online** trên cụm ([CONTRACT.md](CONTRACT.md) mục 2.4, 7.1).

| Việc | Chạy ở đâu | Lệnh |
|---|---|---|
| Huấn luyện, chọn ngưỡng | Máy cá nhân Linux/WSL, `pyspark==3.5.3`, Java 17, RAM ≥ 4 GB | `python -m ml.train_models --source raw --forecast-noise 0.0 --save-models` (chạy từ thư mục gốc dự án) |
| Baseline (nhẹ) | Cụm Docker | `docker exec -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit ml/run_stage1_baselines.py` |
| Kiểm thử chấp nhận mô hình | Cụm Docker | `docker exec spark-master /opt/spark/bin/spark-submit /opt/app/ml/test_inference_docker.py --send-sandbox` (thêm `--write-pg` để thử ghi PostgreSQL; ghi vào bảng thật nên phải dọn sau, mục 7.5) |

- **Không** chạy `train_models.py` trên cụm: Random Forest (`maxBins=256`) cần nhiều RAM hơn container cho phép, job sẽ dừng vì `OutOfMemoryError`.
- **Không** chạy script `ml/` bằng Python của venv trên Windows: venv chỉ có thư viện cho Producer.
- Hàm tạo SparkSession của `ml/` tự nhận biết: chạy bằng `python` trực tiếp thì dùng chế độ local (4 GB); chạy bằng `spark-submit` thì dùng cấu hình của cụm.
- Mỗi lần cập nhật `ml/artifacts/`: commit cả thư mục, TV1 chạy kiểm thử chấp nhận trên cụm rồi mới merge vào `main`.
- Dự báo và cảnh báo trong pipeline được ghi vào `predictions`, `flood_alerts` và topic `flood-alerts` theo [CONTRACT.md](CONTRACT.md) mục 4.1, 8; ghi bằng `ON CONFLICT`. Topic `flood-alerts` chỉ nhận kịch bản B.
- **Thí nghiệm trên dữ liệu nhiễu:** nối `readings.parquet` với `ground_truth.parquet` theo (`station_id`, `event_time`); đầu vào là `water_level_m`, nhãn là `level_true` và `flood_event_occurred` ([CONTRACT.md](CONTRACT.md) mục 5.1).

### 7.4. Producer: phát dữ liệu cảm biến vào Kafka (TV1)

Chạy trên máy, trong venv, từ thư mục gốc dự án. Cần có `data/noisy/v1/readings.parquet` (mục 7.1).

| Việc | Lệnh |
|---|---|
| Chạy thử 3 ngày vào `sandbox` | `python producer/producer.py --topic sandbox --start 2022-01-01 --end 2022-01-03` |
| Chạy thật vào `sensor-raw` (cùng lúc với job streaming) | `python producer/producer.py` |
| Chạy nhanh hơn | thêm `--days-per-sec 10` |

- Mặc định phát 25/12/2021 → 31/12/2024 (1.103 ngày, 55.150 bản tin), 1 ngày/giây (khoảng 18 phút). Dừng giữa chừng bằng `Ctrl+C`: Producer vẫn gửi nốt hàng đợi và in tổng kết.
- Kết thúc đúng: `Kết thúc: xác nhận N | lỗi gửi 0 | sai schema 0 | còn trong hàng đợi 0`.
- Kiểm tra trên Kafka UI (Topics → tên topic → Messages): key là mã trạm, value đủ 10 trường; tìm `"water_level_m":null` để thấy bản tin mất số liệu. Số bản tin theo partition: `kafka-get-offsets.sh` (mục 9).
- Chưa chạy vào `sensor-raw` khi chưa có job streaming: Kafka không có volume, `docker compose down` là mất hết bản tin.

### 7.5. Pipeline streaming: tầng Bronze + Silver + Gold (TV1)

Ba tầng chạy trong **một ứng dụng Spark** (`streaming/pipeline.py`): Bronze và Silver là hai truy vấn streaming, mỗi truy vấn một checkpoint riêng; Gold là hàm gọi trong lô của Silver. Chạy trong container, **một terminal riêng** (dừng bằng `Ctrl+C`); Producer chạy song song ở terminal khác (venv). Chi tiết: [CONTRACT.md](CONTRACT.md) mục 2.4, 3.3–3.6.

**Điều kiện trước khi chạy** (làm một lần; `pg` là hàm tắt ở mục 9, *PostgreSQL*):

1. Bảng `stations` có đủ 50 trạm: `sensor_readings` có khóa ngoại tới bảng này, và Silver lấy `basin` từ đây. Database tạo mới thì `03_seed_stations.sql` tự chạy; database đã có thì nạp tay rồi kiểm tra (10 lưu vực, tổng 50 trạm):

   ```powershell
   docker exec postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -f /docker-entrypoint-initdb.d/03_seed_stations.sql'
   "SELECT basin, count(*) FROM stations GROUP BY basin ORDER BY 1;" | pg
   ```

2. Database tạo trước CONTRACT v0.8 thì thêm cột `fault_reason`:

   ```powershell
   "ALTER TABLE sensor_readings ADD COLUMN IF NOT EXISTS fault_reason TEXT;" | pg
   ```

3. Có `ml/artifacts/` (mô hình + `thresholds.yaml`) và kiểm thử chấp nhận đã chạy được (mục 7.3).

**Chạy:**

| Việc | Lệnh |
|---|---|
| Thử trên `sandbox` (ghi vào `data/lake/_sandbox/`) | `docker exec -it -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit --conf spark.sql.shuffle.partitions=10 streaming/pipeline.py --topic sandbox` |
| Chạy thật trên `sensor-raw` | Như trên, bỏ `--topic sandbox` |
| Chỉ Bronze | `docker exec -it spark-master /opt/spark/bin/spark-submit /opt/app/streaming/bronze.py --topic sandbox` |
| Chỉ Silver: xử lý hết Bronze đang có rồi dừng | `docker exec -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit --conf spark.sql.shuffle.partitions=10 streaming/silver.py --topic sandbox --available-now` |
| Tùy chọn của `pipeline.py` | `--alert-topic <topic>` (mặc định `flood-alerts` khi chạy thật, `sandbox` khi thử); `--no-gold` (chỉ Bronze + Silver); `--trigger "20 seconds"` (chu kỳ dài hơn, hết cảnh báo `falling behind`) |

- `-w /opt/app -e PYTHONPATH=/opt/app`: để Python tìm thấy package `streaming`, `common`. `--conf spark.sql.shuffle.partitions=10`: bắt buộc, vì số partition của trạng thái Kalman bị khóa trong checkpoint Silver; `pipeline.py` báo lỗi nếu thiếu.
- Khi khởi động in `[gold] đã nạp mô hình A, B (ngưỡng B = ...)`. Mỗi lô in `[bronze] batch N: hợp lệ X, dead-letter Y, ...`, `[silver] batch N: X dòng, Y cờ lỗi, ... s, trễ TB ... ms` rồi `[gold] batch N: X trạm-ngày (Y dòng A+B), Z cảnh báo B, ...`. Các lô đầu Gold báo `chưa đủ lịch sử` (cần 6 ngày liền trước). Lô đầu tiên sau khi khởi động có độ trễ lớn nếu đọc bản tin tồn đọng.
- Producer chạy 1 ngày/giây: độ trễ Bronze ~6 s, Silver ~26 s, Gold ~40 s. Một lô Silver + Gold mất ~20 s (> trigger 10 s) nên Silver/Gold có ít lô hơn Bronze, mỗi lô lớn hơn; dữ liệu không mất.
- Phát lại bản tin đã xử lý: Bronze vẫn ghi (không loại trùng), Silver và Gold **không in lô nào** (Kalman bỏ ngày đã xử lý), số dòng `sensor_readings`, `predictions`, `flood_alerts` không đổi.
- Thử trên `sandbox`: cảnh báo của Gold quay lại chính topic `sandbox`, Bronze đưa chúng vào dead-letter. Số dead-letter tăng thêm đúng bằng số cảnh báo; khi chạy thật cảnh báo vào `flood-alerts` nên không xảy ra.
- Thử dead-letter: gửi bản tin sai thẳng vào topic, không qua Producer:

  ```powershell
  docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic sandbox --property parse.key=true --property key.separator=:
  ```

  rồi gõ ví dụ `ASIA_0002:day khong phai json`, `Ctrl+C` để thoát.
- Kiểm tra kết quả và chỉ số: mục 9 (*Spark*, *PostgreSQL*). Chạy lại khi không có bản tin mới thì **không có lô nào** (checkpoint đã ghi nhớ).
- Dọn sau khi thử (dừng pipeline trước; lệnh `DELETE` xóa **toàn bộ** dữ liệu bốn bảng, bảng `stations` giữ nguyên: chỉ dùng khi bảng đang chứa dữ liệu thử):

  ```powershell
  docker exec spark-master rm -rf /opt/app/data/lake/_sandbox /opt/app/data/lake/_checkpoints/bronze_sandbox /opt/app/data/lake/_checkpoints/silver_sandbox /opt/app/data/lake/_gold_smoke_test
  "DELETE FROM flood_alerts; DELETE FROM predictions; DELETE FROM sensor_readings; DELETE FROM pipeline_metrics;" | pg

  # Làm rỗng topic sandbox: Kafka xóa topic không đồng bộ, nên chờ vài giây rồi mới tạo lại
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic sandbox
  Start-Sleep -Seconds 5
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic sandbox --partitions 5 --replication-factor 1
  docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic sandbox
  ```

  Kết quả đúng: lệnh cuối in 5 dòng `sandbox:<partition>:0`. Nếu `--create` báo `marked for deletion`, chờ thêm vài giây rồi chạy lại.

**Sinh lại `03_seed_stations.sql`** khi TV2 cập nhật `data/raw/stations_clean.csv` (sinh bằng `streaming/tv2_clean_dataset.py`). Chạy trong PowerShell từ thư mục gốc dự án, rồi nạp lại như bước 1 ở trên và commit file:

```powershell
$rows = Import-Csv data\raw\stations_clean.csv -Encoding UTF8 | ForEach-Object {
    $name    = $_.station_name -replace "'", "''"
    $country = $_.country -replace "'", "''"
    $lat = if ($_.lat) { $_.lat } else { 'NULL' }
    $lon = if ($_.lon) { $_.lon } else { 'NULL' }
    "  ('$($_.station_id)', '$name', '$($_.basin)', '$country', $lat, $lon)"
}
$sql = "-- 50 tram tu data/raw/stations_clean.csv (TV2). Sinh lai khi file CSV thay doi.`n" +
       "INSERT INTO stations (station_id, station_name, basin, country, lat, lon) VALUES`n" +
       ($rows -join ",`n") + "`n" +
       "ON CONFLICT (station_id) DO UPDATE SET station_name = EXCLUDED.station_name, basin = EXCLUDED.basin,`n" +
       "    country = EXCLUDED.country, lat = EXCLUDED.lat, lon = EXCLUDED.lon;`n"
[IO.File]::WriteAllText("$PWD\infra\postgres\init\03_seed_stations.sql", $sql, (New-Object System.Text.UTF8Encoding $false))
```

- Dấu `'` trong tên được nhân đôi để câu SQL không vỡ; `ON CONFLICT ... DO UPDATE` cho phép nạp lại nhiều lần.
- Ghi UTF-8 **không BOM**: ký tự BOM ở đầu file làm `psql` báo lỗi cú pháp.

### 7.6. Quy trình thực hiện đề tài từ đầu đến cuối

Toàn bộ đề tài đi qua các giai đoạn dưới đây; mỗi giai đoạn dùng sản phẩm của giai đoạn trước. Lệnh `pg` là hàm tắt ở mục 9 (*PostgreSQL*); cách gọi chi tiết từng script ở mục 7.7.

| # | Giai đoạn | Người | Sản phẩm | Dùng ở |
|---|---|---|---|---|
| 1 | Hạ tầng | TV1 | `docker-compose.yml`, image Spark, PostgreSQL (5 bảng), Grafana, 3 topic Kafka | Mọi giai đoạn |
| 2 | Làm sạch + EDA | TV2 | `data/lake/clean/`, `data/raw/stations_clean.csv`, `data/eda/`, notebook EDA | 3 (bảng `stations`), báo cáo |
| 3 | Giả lập cảm biến IoT | TV1 | `data/noisy/v1/readings.parquet` + `ground_truth.parquet`, Producer | 4, 5, 6 |
| 4 | Kalman + phát hiện cảm biến hỏng | TV2 | `common/kalman.py`, `common/kalman_params.json` (chỉ train), `data/lake/silver_batch/`, bảng điểm | 5, 6 (tầng Silver) |
| 5 | Mô hình dự báo | TV3 | `ml/artifacts/`: 4 mô hình (hồi quy, phân loại × kịch bản A, B) + `thresholds.yaml` | 6 (tầng Gold) |
| 6 | Streaming + cảnh báo sớm | TV1 | `streaming/pipeline.py`: Bronze → Silver → Gold, bảng kết quả, topic `flood-alerts` | 7, 8 |
| 7 | Trực quan hóa | TV2 | Dashboard 01, 02 (mục 7.2) | 8 |
| 8 | Chạy toàn bộ, đánh giá, báo cáo | Cả nhóm | Số liệu đối soát, hiệu năng, độ chính xác; bản sao lưu; hình chụp | Báo cáo, demo |

```
A. Chuẩn bị ──► B. Chạy luồng ──► C. Theo dõi ──► D. Đối soát ──► E. Đánh giá ──► F. Lưu kết quả
   (một lần)       pipeline +        Spark UI,       số dòng,         Silver, Gold     sao lưu, hình,
                   Producer          Kafka UI,       hiệu năng        so ground truth  tag phiên bản
                                     dashboard                                          (G. chạy lại)
```

**A. Chuẩn bị (một lần trên mỗi máy)**

| # | Việc | Lệnh / tham chiếu | Kết quả đúng |
|---|---|---|---|
| A1 | Cài đặt, `.env`, venv, build và khởi động hạ tầng | Mục 6.2, 6.4 | `docker compose ps -a` đúng bảng ở mục 6.4 |
| A2 | Đặt `station_daily_data_full.csv` vào `data/raw/`, sinh dữ liệu nhiễu (TV1) | `docker exec spark-master python3 /opt/app/common/noise.py` | ~11,7% ngày bất thường; `event_time` kiểu `timestamp[us, tz=UTC]` (lệnh kiểm tra ở mục 9) |
| A3 | Làm sạch dữ liệu, sinh `stations_clean.csv` (TV2) | `docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_clean_dataset.py` | 456.600 dòng, 50 trạm |
| A4 | Nạp bảng `stations` (database mới thì tự chạy) | Mục 7.5, *Điều kiện trước khi chạy* | `"SELECT count(*) FROM stations;" \| pg` = 50 |
| A5 | (Tùy chọn) Kalman dạng batch, bảng điểm cho báo cáo (TV2) | `docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_kalman_batch.py` | Test: RMSE 1,835 → 0,422 m; P/R 0,873 / 0,760 |
| A6 | Kiểm thử chấp nhận mô hình (TV3) | Mục 7.3 | Chạy hết không lỗi; dọn nếu dùng `--write-pg` |
| A7 | Nạp dashboard (TV2) | `docker compose restart grafana` | Thư mục **Flood Prediction** có dashboard 01, 02 |

**B. Chạy luồng trên `sensor-raw`** (muốn thử thì thêm `--topic sandbox` cho cả hai lệnh). Nếu đã từng chạy, làm bước G trước để bắt đầu từ trạng thái sạch.

1. Kiểm tra http://localhost:8080 không còn ứng dụng nào đang chạy.
2. **Terminal 1**: khởi động pipeline, đợi tới khi thấy `[gold] đã nạp mô hình`, `Bronze đang chạy` và `[silver] ...`:

   ```powershell
   docker exec -it -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit --conf spark.sql.shuffle.partitions=10 streaming/pipeline.py
   ```

3. **Terminal 2** (venv): phát dữ liệu 25/12/2021 → 31/12/2024 (55.150 bản tin, ~18,5 phút):

   ```powershell
   python producer\producer.py
   ```

4. Producer báo `Kết thúc: xác nhận 55150 | lỗi gửi 0 | ...`; chờ tới khi terminal 1 không còn lô mới (vài chu kỳ), rồi `Ctrl+C` ở terminal 1.

**C. Theo dõi trong khi chạy**

| Ở đâu | Xem gì |
|---|---|
| Terminal 1 | Mỗi lô `[bronze]` → `[silver]` → `[gold]`; 6 ngày đầu Gold báo `chưa đủ lịch sử`; cảnh báo `falling behind` là bình thường |
| http://localhost:4040, tab **Structured Streaming** | Hai truy vấn `bronze_sensor-raw`, `silver_sensor-raw`: tốc độ vào và xử lý, thời lượng lô |
| http://localhost:8085 (Kafka UI) | Số bản tin `sensor-raw` tăng dần; `flood-alerts` có cảnh báo trong các mùa lũ (tháng 7–10) |
| Dashboard 02 | Thông lượng, độ trễ ba tầng; tổng số bản ghi tăng theo thời gian thực |
| Dashboard 01 | Chọn **2022-01-01 → 2025-01-01**, kịch bản **B**, một trạm có cảnh báo (tìm bằng `"SELECT station_id, count(*) FROM flood_alerts GROUP BY 1 ORDER BY 2 DESC LIMIT 5;" \| pg`); đổi sang **A** để thấy khác biệt giữa hai kịch bản (mục 5.4) |

**D. Đối soát sau khi chạy**

```powershell
"SELECT count(*) AS dong, min(event_time), max(event_time), sum(fault_flag) AS co_loi, count(*) FILTER (WHERE level_filtered IS NULL) AS null_loc FROM sensor_readings;" | pg
"SELECT scenario, count(*), min(event_time), max(event_time) FROM predictions GROUP BY scenario ORDER BY 1;" | pg
"SELECT scenario, count(*) FROM flood_alerts GROUP BY scenario;" | pg
"SELECT stage, count(*) AS so_lo, sum(records) AS ban_ghi, round(avg(latency_ms)) AS tre_tb_ms, round(avg(throughput_rps)) AS rps_tb FROM pipeline_metrics WHERE batch_id > 0 AND records > 0 GROUP BY stage ORDER BY 1;" | pg
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flood-alerts
```

Kết quả lần chạy toàn bộ ngày 10/12/2026 (chạy một lần, không gián đoạn; dùng để so sánh khi chạy lại):

| Kiểm tra | Kết quả | Giải thích |
|---|---|---|
| `sensor_readings` | **55.150** dòng, 25/12/2021 → 31/12/2024, `null_loc` = 0 | 50 trạm × 1.103 ngày; ngày mất số liệu đều được Kalman điền giá trị |
| Cờ lỗi cảm biến | **4.122** dòng (7,5%) | Đúng bằng tỷ lệ gắn cờ 0,075 của Kalman dạng batch (TV2) |
| `predictions` | A **54.850** (01/01/2022 → 01/01/2025); B **54.800** (01/01/2022 → 31/12/2024) | 6 ngày làm nóng đầu tiên không dự báo; B bỏ ngày cuối chuỗi vì không có `rainfall_forecast_next` |
| `flood_alerts` | **1.139**, chỉ kịch bản B | 2,08% số dự báo B, tỷ lệ ngày ngập thật 2,36% (mục E) |
| Topic `flood-alerts` | offset **1.139** | Bằng `flood_alerts`: không có cảnh báo gửi trùng |
| `pipeline_metrics` (lô > 0) | Bronze 112 lô, 55.150 bản tin; Silver 65 lô, 55.000 dòng; Gold 65 lô, 109.650 dòng dự báo | Silver thiếu 150 dòng vì lô 0 (3 ngày đầu) bị loại khỏi truy vấn; Silver/Gold ít lô hơn Bronze vì Spark gộp lô khi một lô dài hơn trigger |

| Tầng | Độ trễ trung bình từ `sent_at` | Tốc độ xử lý trung bình |
|---|---|---|
| Bronze | 6,3 s | 107 bản tin/s |
| Silver | 26,0 s | 137 dòng/s |
| Gold | 35,6 s | 182 dòng dự báo/s (A + B) |

Dữ liệu đến với tốc độ 50 bản tin/s (1 ngày/giây × 50 trạm); mọi tầng xử lý nhanh hơn tốc độ đến nên hệ thống theo kịp.

**E. Đánh giá so với ground truth** (chạy trong container `spark-master`; đọc kết quả từ PostgreSQL, nhãn từ `ground_truth.parquet`; chỉ tính 2022–2024)

```powershell
@'
import os, numpy as np, pandas as pd, psycopg2
gt = pd.read_parquet("/opt/app/data/noisy/v1/ground_truth.parquet",
                     columns=["station_id", "event_time", "level_true", "level_noisy", "fault_type", "flood_event_occurred"])
conn = psycopg2.connect(host="postgres", dbname=os.environ["POSTGRES_DB"],
                        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
sr = pd.read_sql("SELECT station_id, event_time, level_filtered, fault_flag FROM sensor_readings", conn)
pr = pd.read_sql("SELECT station_id, event_time FROM predictions WHERE scenario = 'B'", conn)
al = pd.read_sql("SELECT station_id, event_time FROM flood_alerts", conn)
conn.close()
for d in (gt, sr, pr, al):
    d["day"] = pd.to_datetime(d["event_time"], utc=True).dt.strftime("%Y-%m-%d")
k = ["station_id", "day"]
rmse = lambda a, b: float(np.sqrt(np.mean((a - b) ** 2)))

s = sr.merge(gt, on=k)
s = s[s.day >= "2022-01-01"]
m = s.level_noisy.notna()
print("SILVER 2022-2024:", len(s), "dong")
print(f"  RMSE: tho {rmse(s.level_noisy[m], s.level_true[m]):.3f} m | sau Kalman (ngay co so do) {rmse(s.level_filtered[m], s.level_true[m]):.3f} m | moi ngay {rmse(s.level_filtered, s.level_true):.3f} m")
pos = s.fault_type.isin(["spike", "stuck", "drift", "dropout"]); f = s.fault_flag == 1
tp, fp, fn = int((pos & f).sum()), int((~pos & f).sum()), int((pos & ~f).sum())
print(f"  Bat loi cam bien: Precision {tp / (tp + fp):.3f} | Recall {tp / (tp + fn):.3f}")

al["alert"] = 1
g = pr.merge(gt, on=k).merge(al[k + ["alert"]], on=k, how="left").fillna({"alert": 0})
a = g.alert == 1; y = g.flood_event_occurred == 1
tp, fp, fn = int((a & y).sum()), int((a & ~y).sum()), int((~a & y).sum())
print("GOLD kich ban B:", len(g), "ngay du bao |", int(y.sum()), "ngay ngap that |", int(a.sum()), "canh bao")
print(f"  Canh bao: Precision {tp / (tp + fp):.3f} | Recall {tp / (tp + fn):.3f}")
'@ | docker exec -i spark-master python3 -
```

| Dòng in ra | Ý nghĩa | So với |
|---|---|---|
| RMSE thô / sau Kalman | Sai số mực nước trước và sau lọc trên tập test, tính trên dữ liệu **streaming** | Kalman batch của TV2: 1,835 → 0,422 m (ngày có số đo), 0,498 m (mọi ngày). Lệch nhỏ vì luồng bắt đầu "lạnh" từ 25/12/2021 |
| Bắt lỗi cảm biến | Precision/Recall của `fault_flag` so với `fault_type` (spike, stuck, drift, dropout) | TV2: 0,873 / 0,760 |
| Cảnh báo | Precision/Recall của `flood_alerts` so với `flood_event_occurred` của ngày được dự báo | Kết quả offline của TV3 (ngưỡng chọn để Recall ≥ 0,90). Mô hình được huấn luyện với mực nước thật, trong luồng nhận `level_filtered` (CONTRACT mục 10, #10) |

Dòng `UserWarning ... SQLAlchemy` của pandas không ảnh hưởng kết quả.

**F. Lưu kết quả** (trước mọi lần dọn tiếp theo)

```powershell
# Sao lưu dữ liệu 4 bảng kết quả (UTF-8, không qua chuyển hướng của PowerShell)
docker exec postgres sh -c 'pg_dump -U $POSTGRES_USER -d $POSTGRES_DB --data-only -t sensor_readings -t predictions -t flood_alerts -t pipeline_metrics -f /tmp/final_run.sql'
docker cp postgres:/tmp/final_run.sql .\final_run.sql
```

- Chụp màn hình: dashboard 01 (06–12/2024, kịch bản B và A, một trạm có cảnh báo), dashboard 02, tab Structured Streaming, log `[bronze]`/`[silver]`/`[gold]`, kết quả bước D và E.
- Gắn tag phiên bản sau khi merge mọi PR: `git tag v1.0; git push origin v1.0`.
- **Không commit** file sao lưu (mục 12).

**G. Chạy lại từ đầu hoặc khôi phục kết quả**

Chạy lại từ đầu (xóa kết quả lần trước; bảng `stations` và dữ liệu nhiễu giữ nguyên):

```powershell
docker exec spark-master rm -rf /opt/app/data/lake/bronze /opt/app/data/lake/bronze_deadletter /opt/app/data/lake/silver /opt/app/data/lake/gold /opt/app/data/lake/_checkpoints/bronze_sensor-raw /opt/app/data/lake/_checkpoints/silver_sensor-raw
"TRUNCATE flood_alerts, predictions, sensor_readings, pipeline_metrics RESTART IDENTITY;" | pg
docker compose down
docker compose up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

- `docker compose down` + `up -d` làm rỗng mọi topic Kafka; PostgreSQL, Grafana giữ nguyên.
- Phải xóa **cả hai** checkpoint: `bronze_*` vì Kafka đếm offset lại từ 0; `silver_*` vì trạng thái Kalman thuộc lần chạy cũ.
- Chờ `kafka` healthy và `--list` có đủ 3 topic rồi làm lại bước B.

Khôi phục kết quả đã sao lưu (để demo dashboard mà không chạy lại ~20 phút):

```powershell
"TRUNCATE flood_alerts, predictions, sensor_readings, pipeline_metrics RESTART IDENTITY;" | pg
docker cp .\final_run.sql postgres:/tmp/final_run.sql
docker exec postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -f /tmp/final_run.sql'
```

### 7.7. Tra cứu script và hàm theo thành viên

Mọi lệnh `spark-submit` chạy từ PowerShell trên máy, job chạy trong container (CONTRACT mục 2.4). Script import package `streaming`, `common`, `ml` thì thêm `-w /opt/app -e PYTHONPATH=/opt/app`.

#### TV1: hạ tầng, dữ liệu cảm biến, pipeline streaming

| Thành phần | Chức năng | Cách chạy / gọi | Đầu vào → đầu ra |
|---|---|---|---|
| `docker-compose.yml`, `infra/` | Hạ tầng Kafka, Spark, PostgreSQL, Grafana; script khởi tạo database | Mục 6 | — |
| `common/noise.py` | Sinh dữ liệu cảm biến nhiễu + ground truth (seed 42) | `docker exec spark-master python3 /opt/app/common/noise.py [--config <yaml>] [--station ASIA_0001]` (`--station`: xem thử một trạm, không ghi file) | CSV gốc + `common/noise_config.yaml` → `data/noisy/v1/readings.parquet`, `ground_truth.parquet` |
| `infra/postgres/init/03_seed_stations.sql` | Nạp 50 trạm | Sinh lại và nạp: mục 7.5 | `data/raw/stations_clean.csv` → bảng `stations` |
| `producer/producer.py` | Phát bản tin nhiễu vào Kafka, kiểm tra JSON Schema | `python producer\producer.py [--topic sandbox] [--start YYYY-MM-DD] [--end YYYY-MM-DD] [--days-per-sec N] [--bootstrap localhost:9094]` | `readings.parquet` → topic (mặc định `sensor-raw`, 25/12/2021 → 31/12/2024, 1 ngày/giây) |
| `streaming/pipeline.py` | Chạy Bronze + Silver + Gold trong một ứng dụng | `... spark-submit --conf spark.sql.shuffle.partitions=10 streaming/pipeline.py [--topic sandbox] [--alert-topic <topic>] [--no-gold] [--trigger "20 seconds"]` | Topic Kafka → Parquet, PostgreSQL, topic cảnh báo |
| `streaming/bronze.py` | Tầng Bronze; chạy riêng hoặc gọi `start_bronze(spark, topic, trigger)` | `... spark-submit /opt/app/streaming/bronze.py [--topic sandbox] [--trigger "10 seconds"]` | Kafka → `bronze/`, `bronze_deadletter/`, `pipeline_metrics` |
| `streaming/silver.py` | Tầng Silver; chạy riêng hoặc gọi `start_silver(spark, topic, trigger, available_now, gold)` | `... spark-submit --conf spark.sql.shuffle.partitions=10 streaming/silver.py [--topic sandbox] [--available-now]` | `bronze/` → `silver/`, `sensor_readings`, `pipeline_metrics` |
| `streaming/gold.py` | Tầng Gold; `make_gold_step(spark, topic, alert_topic)` trả hàm `run(silver_df, batch_id)` để Silver gọi | Không chạy riêng; dùng qua `pipeline.py` | Lô Silver + lịch sử `sensor_readings` → `predictions`, `flood_alerts`, `gold/`, topic cảnh báo |
| Hằng số `BRONZE_DDL` (`bronze.py`) | Schema Parquet của Bronze, Silver dùng để đọc luồng | Đổi cột Bronze thì sửa cùng lúc | — |

#### TV2: làm sạch, EDA, Kalman filter và phát hiện cảm biến hỏng

Chi tiết: [docs/tv2_huong_dan.md](docs/tv2_huong_dan.md); số liệu: [docs/tv2_bao_cao_kalman.md](docs/tv2_bao_cao_kalman.md).

| Thành phần | Chức năng | Cách chạy / gọi | Đầu vào → đầu ra |
|---|---|---|---|
| `streaming/tv2_clean_dataset.py` | Làm sạch CSV, sửa tọa độ/quốc gia, kiểm tra chất lượng, bảng EDA | `docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/tv2_clean_dataset.py` | CSV gốc → `data/lake/clean/station_daily/`, `data/raw/stations_clean.csv`, `data/eda/` |
| `streaming/tv2_kalman_fit.py` | Ước lượng tham số Kalman từng trạm + dò ngưỡng phát hiện (chỉ train 2000–2018) | `... spark-submit /opt/app/streaming/tv2_kalman_fit.py` (~5 phút). **Ghi đè** `common/kalman_params.json` đang có trên Git: chỉ chạy khi chủ động ước lượng lại | `data/noisy/v1/` → `common/kalman_params.json`, `data/reports/kalman/` |
| `streaming/tv2_kalman_batch.py` | Kalman dạng batch 2000–2024 + bảng điểm RMSE, Precision/Recall, theo đợt | `... spark-submit /opt/app/streaming/tv2_kalman_batch.py` (~1 phút) | `data/noisy/v1/` → `data/lake/silver_batch/`, `data/reports/kalman/*.csv` |
| `streaming/tv2_kalman_stream.py` | Kiểm thử "streaming trùng khớp batch" | `... tv2_kalman_stream.py --prepare --stations 5 [--days-per-file 30] [--start-year 2022]` rồi `... --source file --fresh --available-now --verify`. Chế độ Kafka: `--source kafka --topic sandbox` | `readings.parquet` → `data/noisy/stream_input/`, `data/lake/silver_stream/` (xóa được) |
| `common/kalman.py` | Hàm Kalman + phát hiện lỗi cho một trạm | `KalmanConfig.from_json()`; batch: `df.groupBy("station_id").applyInPandas(make_batch_fn(cfg), schema=output_schema(df.schema))`; streaming: `applyInPandasWithState(make_stateful_fn(cfg, out_schema.fieldNames()), out_schema, STATE_DDL, "append", "NoTimeout")`; pandas trực tiếp: `filter_station(pdf, cfg, state=None)` | `station_id`, `event_time`, `rainfall_mm`, `water_level_m` → thêm `level_filtered`, `innovation`, `innovation_z`, `fault_flag`, `fault_reason` |
| `common/spark_utils.py` | Tiện ích Spark | `ship_common_package(spark)` (gửi `common/` cho executor, gọi trước `applyInPandas*`); `read_noisy(spark, "readings" \| "ground_truth")`; `read_station_basins(spark)`; `data_dir()` | — |
| `tests/test_kalman.py` | Kiểm thử nhanh hàm Kalman, không cần Spark | `pip install pytest` rồi `python -m pytest tests -q` (venv) | — |
| `notebooks/` | EDA, đánh giá Kalman, hình cho báo cáo | `pip install -r notebooks/requirements.txt`, `cd notebooks; jupyter lab` (venv) | Đọc `data/eda/`, `data/reports/` |
| Dashboard Grafana | Trực quan hóa | Mục 7.2 | PostgreSQL → `infra/grafana/provisioning/dashboards/json/` |

#### TV3: học máy, dự báo và cảnh báo

| Thành phần | Chức năng | Cách chạy / gọi | Đầu vào → đầu ra |
|---|---|---|---|
| `ml/config.py` | Đường dẫn, mốc chia train/val/test (2018 / 2019–2021 / 2022–2024), danh sách đặc trưng kịch bản A, B | Import: `from ml.config import FEATURES_SCENARIO_B, ...` | — |
| `ml/train_models.py` | Huấn luyện mô hình hồi quy + phân loại, chọn ngưỡng trên validation | **Offline** trên máy cá nhân (mục 7.3): `python -m ml.train_models --source raw --forecast-noise 0.0 --save-models` | Dữ liệu lịch sử → `ml/artifacts/` |
| `ml/run_stage1_baselines.py` | Baseline Persistence, Climatology | `docker exec -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit ml/run_stage1_baselines.py` | CSV gốc → `ml/reports/` |
| `ml/test_inference_docker.py` | Kiểm thử chấp nhận mô hình trên cụm | `... spark-submit /opt/app/ml/test_inference_docker.py [--send-sandbox] [--write-pg]` | `ml/artifacts/` → `data/lake/_gold_smoke_test/` (xóa được); `--write-pg` ghi bảng thật |
| `compute_gold_features(df, level_col="level_filtered")` (`ml/inference.py`) | Tính đặc trưng (độ trễ mưa, tổng mưa 3/7 ngày, độ trễ mực nước, tháng, mùa) | Đầu vào phải có đủ **6 ngày liền trước** cho mỗi trạm (cửa sổ đếm theo số dòng) | `station_id`, `event_time`, `rainfall_mm`, `soil_moisture_percent`, cột mực nước, `rainfall_forecast_next`, `monsoon_season` |
| `FloodPredictor(scenarios=("A", "B"))` + `.predict(df, scenarios=None, alert_scenarios=("B",))` | Nạp 4 mô hình + ngưỡng; dự báo (hồi quy `level_pred` + phân loại `flood_prob`) và cảnh báo | Nạp một lần, gọi nhiều lần; `predictor.thresholds["B"]` là ngưỡng đang dùng | Đặc trưng ngày t → (`predictions_df`, `alerts_df`), `event_time` = t+1 |
| `write_predictions_to_pg(df, pg)`, `write_alerts_to_pg(df, pg)` | Ghi idempotent vào `predictions`, `flood_alerts` | `pg = get_pg_config_from_env()` (đọc `POSTGRES_*` trong container) | — |
| `write_alerts_to_kafka(alerts_df, topic=...)`, `format_alerts_for_kafka(alerts_df)` | Gửi cảnh báo JSON (CONTRACT mục 4.1), key = `station_id` | Khi thử luôn dùng `topic="sandbox"` | — |

---

## 8. Dịch vụ và địa chỉ kết nối

| Dịch vụ | Image | Từ trong Docker | Từ máy (Windows) |
|---|---|---|---|
| Kafka (KRaft, 1 broker) | `apache/kafka:3.9.0` | `kafka:9092` | `localhost:9094` |
| Kafka UI | `provectuslabs/kafka-ui:v0.7.2` | — | http://localhost:8085 |
| PostgreSQL | `postgres:16` | `postgres:5432` | `localhost:${POSTGRES_HOST_PORT}` (mặc định 5433) |
| Spark master | `floodprediction/spark:3.5.3` | `spark://spark-master:7077` | http://localhost:8080 |
| Spark worker | `floodprediction/spark:3.5.3` | — | http://localhost:8081 |
| Ứng dụng Spark đang chạy | — | — | http://localhost:4040 (chỉ khi có job) |
| Grafana | `grafana/grafana:11.3.0` | `grafana:3000` | http://localhost:3000 |

**Tài khoản**

| Tài khoản | Dùng cho | Quyền |
|---|---|---|
| `POSTGRES_USER` (`floodprediction`) | Pipeline Spark, quản trị database | Chủ sở hữu |
| `grafana_reader` | Datasource `FloodDB` của Grafana | Chỉ `SELECT` |
| `GRAFANA_ADMIN_USER` | Đăng nhập giao diện Grafana | Quản trị Grafana |

---

## 9. Lệnh thường dùng

### Docker Compose

| Lệnh | Tác dụng |
|---|---|
| `docker compose up -d` | Khởi động; tạo lại container khi cấu hình/biến môi trường thay đổi |
| `docker compose ps -a` | Xem trạng thái, kể cả container đã thoát |
| `docker compose logs -f <dịch-vụ>` | Xem log trực tiếp (`Ctrl+C` để thoát) |
| `docker compose logs <dịch-vụ> \| Select-String -Pattern "error"` | Lọc dòng log có chữ "error" (PowerShell) |
| `docker compose restart <dịch-vụ>` | Khởi động lại container cũ (không nạp biến môi trường mới) |
| `docker compose down` | Tắt hệ thống. **Dữ liệu Kafka mất**, dữ liệu PostgreSQL, Grafana **giữ lại** |
| `docker compose down -v` | Tắt và **xóa cả volume**: mất toàn bộ dữ liệu PostgreSQL, Grafana. Chỉ dùng khi muốn làm lại từ đầu |
| `docker exec <container> sh -c 'echo ${#BIEN}'` | In **độ dài** một biến môi trường trong container (kiểm tra đã nhận mật khẩu mà không in mật khẩu ra) |

### Kafka

```powershell
# Danh sách topic
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

# Chi tiết một topic
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic sensor-raw

# Số bản tin trong từng partition
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic sensor-raw

# Đọc bản tin (kèm key và partition)
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic sandbox --from-beginning --max-messages 10 --property print.key=true --property print.partition=true

# Consumer group: offset đã đọc và lag
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group <tên-nhóm>
```

### PostgreSQL

```powershell
# Vào psql bằng user chủ (từ bên trong container: không hỏi mật khẩu)
docker exec -it postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB>

# Vào psql bằng grafana_reader qua mạng (có kiểm tra mật khẩu)
docker exec -it postgres sh -c 'PGPASSWORD=$GRAFANA_DB_PASSWORD psql -h postgres -U grafana_reader -d $POSTGRES_DB'

# Chạy lại script tạo/cập nhật user chỉ đọc
docker exec postgres bash /docker-entrypoint-initdb.d/02_grafana_reader.sh
```

Trong `psql`:

| Lệnh | Xem gì |
|---|---|
| `\l` | Danh sách database |
| `\conninfo` | Đang kết nối database nào, bằng user nào, qua socket hay mạng |
| `\dt`, `\dt+` | Danh sách bảng (kèm dung lượng) |
| `\d <bảng>` | Cấu trúc bảng: cột, kiểu, khóa, chỉ mục, ràng buộc |
| `\di` | Danh sách chỉ mục |
| `\du` | Danh sách user (role) |
| `\q` | Thoát |

Khi kết quả dài hiện `(END)`, nhấn `q` để thoát màn hình phân trang. Dấu nhắc `=#` là user chủ sở hữu, `=>` là user thường.

Đếm số dòng của mọi bảng (dùng để đối soát):

```sql
SELECT 'stations' AS bang, COUNT(*) FROM stations
UNION ALL SELECT 'sensor_readings', COUNT(*) FROM sensor_readings
UNION ALL SELECT 'predictions', COUNT(*) FROM predictions
UNION ALL SELECT 'flood_alerts', COUNT(*) FROM flood_alerts
UNION ALL SELECT 'pipeline_metrics', COUNT(*) FROM pipeline_metrics;
```

**Chạy câu lệnh SQL từ terminal PowerShell: hai cách**

PowerShell 5.1 làm mất dấu `"` nằm bên trong tham số khi gọi chương trình ngoài (`docker`). Lệnh dạng `docker exec postgres sh -c 'psql ... -c "ALTER TABLE ..."'` vì vậy bị cắt: `sh` tách câu SQL theo dấu cách và `psql` chỉ nhận chữ đầu tiên (`syntax error at end of input`, `LINE 1: ALTER`). Dùng một trong hai cách sau:

| Cách | Khi nào dùng | Cách làm |
|---|---|---|
| 1. `psql` tương tác | Gõ nhiều lệnh liên tiếp, xem kết quả dài, dùng lệnh `\d`… | `docker exec -it postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'`, gõ SQL kết thúc bằng `;`, thoát bằng `\q` |
| 2. Đưa SQL qua đường ống | Một câu lệnh, chép từ tài liệu, chạy lặp lại | Khai báo hàm tắt `pg` (mỗi cửa sổ terminal một lần), rồi `"<câu SQL>;" \| pg` |

```powershell
# Khai báo hàm tắt (mỗi cửa sổ terminal một lần)
function pg { $input | docker exec -i postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB' }

# Dùng
"SELECT count(*) FROM stations;" | pg
"\d sensor_readings" | pg
"SELECT stage, count(*) FROM pipeline_metrics GROUP BY stage;" | pg

# Chạy cả một file .sql có sẵn trong container (không có dấu nháy lồng nhau nên không cần đường ống)
docker exec postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -f /docker-entrypoint-initdb.d/03_seed_stations.sql'
```

- `$input` là dữ liệu đưa vào hàm qua dấu `|`; `docker exec -i` mở đầu vào chuẩn của container để `psql` đọc câu SQL từ đó. Câu SQL không đi qua tham số dòng lệnh nên không bị mất dấu nháy.
- `$POSTGRES_USER`, `$POSTGRES_DB` nằm trong nháy đơn nên PowerShell để nguyên; shell **trong container** thay bằng giá trị của nó (PowerShell không đọc `.env`).
- Muốn có sẵn hàm `pg` ở mọi terminal: thêm dòng `function pg {...}` vào file profile của PowerShell (`notepad $PROFILE`, tạo file nếu chưa có).
- Cách 2 không dùng cho việc cần tương tác (phân trang `(END)`, nhập mật khẩu). Trong chuỗi `"..."` của PowerShell, `$` có nghĩa là biến: câu SQL có `$` thì dùng cách 1.

### Spark

```powershell
# Chạy một job (đường dẫn bên trong container)
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/streaming/<file>.py

# Job có input() hoặc job streaming cần dừng bằng Ctrl+C
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/app/streaming/<file>.py

# Ghi đè cấu hình cho một lần chạy
docker exec -it spark-master /opt/spark/bin/spark-submit --conf spark.cores.max=1 /opt/app/streaming/<file>.py

# Khởi động lại cụm Spark (giải phóng ứng dụng bị treo), không ảnh hưởng Kafka, PostgreSQL
docker compose restart spark-master spark-worker

# Log của master/worker
docker compose logs -f spark-worker
```

Job streaming: xóa thư mục `data/lake/_checkpoints/<tên-job>/` khi muốn đọc lại topic từ đầu (dữ liệu sẽ bị ghi lại nếu đích không idempotent), và **luôn xóa sau `docker compose down`** với truy vấn đọc Kafka (`bronze_<topic>`). Checkpoint `silver_<topic>` đọc file Bronze nên giữ nguyên.

Tầng Bronze:

```powershell
# Chạy job Bronze (thử trên sandbox)
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/app/streaming/bronze.py --topic sandbox

# Đếm bản tin hợp lệ, dead-letter và xem lý do lỗi
docker exec spark-master python3 -c "import pandas as pd; v=pd.read_parquet('/opt/app/data/lake/_sandbox/bronze'); d=pd.read_parquet('/opt/app/data/lake/_sandbox/bronze_deadletter'); print('hop le:', len(v), '| dead-letter:', len(d), '| message_id trung:', v['message_id'].duplicated().sum()); print(d[['kafka_key','error_reason']].to_string())"

# Xóa checkpoint của job Bronze (sau docker compose down hoặc khi muốn đọc lại từ đầu)
docker exec spark-master rm -rf /opt/app/data/lake/_checkpoints/bronze_sensor-raw
```

Pipeline Bronze + Silver + Gold (`pg`: hàm tắt ở mục 9, *PostgreSQL*):

```powershell
# Chạy Bronze + Silver + Gold (thử trên sandbox; cảnh báo gửi vào sandbox)
docker exec -it -w /opt/app -e PYTHONPATH=/opt/app spark-master /opt/spark/bin/spark-submit --conf spark.sql.shuffle.partitions=10 streaming/pipeline.py --topic sandbox

# Thư mục Silver: phải có các thư mục basin=...
Get-ChildItem data\lake\_sandbox\silver

# sensor_readings: số dòng, khoảng ngày, số cờ lỗi; null_loc phải bằng 0
"SELECT count(*) AS dong, count(DISTINCT station_id) AS tram, min(event_time), max(event_time), sum(fault_flag) AS co_loi, count(*) FILTER (WHERE level_raw IS NULL) AS null_raw, count(*) FILTER (WHERE level_filtered IS NULL) AS null_loc FROM sensor_readings;" | pg
"SELECT fault_reason, count(*) FROM sensor_readings GROUP BY 1 ORDER BY 2 DESC;" | pg

# Gold: dự báo theo kịch bản (A, B phải bằng nhau), cảnh báo chỉ có kịch bản B
"SELECT scenario, count(*), min(event_time), max(event_time) FROM predictions GROUP BY scenario ORDER BY 1;" | pg
"SELECT scenario, count(*) FROM flood_alerts GROUP BY scenario;" | pg
Get-ChildItem data\lake\_sandbox\gold

# Tóm tắt chỉ số theo tầng (bỏ lô 0, thường chứa bản tin tồn đọng)
"SELECT stage, count(*) AS so_lo, sum(records) AS ban_ghi, round(avg(latency_ms)) AS tre_tb_ms, round(avg(throughput_rps)) AS rps_tb FROM pipeline_metrics WHERE batch_id > 0 GROUP BY stage;" | pg

# Xóa checkpoint Silver: đọc lại toàn bộ Bronze, Kalman bắt đầu lại từ trạng thái ban đầu
docker exec spark-master rm -rf /opt/app/data/lake/_checkpoints/silver_sensor-raw
```

Chỉ số pipeline (trong `psql`):

```sql
SELECT batch_id, stage, records, round(throughput_rps::numeric,1) AS rps,
       round(latency_ms::numeric) AS latency_ms, measured_at
FROM pipeline_metrics ORDER BY id;
```

Khi đọc Parquet bằng pandas, cột thời gian hiện `datetime64[ns]` không kèm múi giờ: giá trị vẫn là giờ UTC (Spark không ghi nhãn múi giờ vào file).

### Dữ liệu nhiễu và Producer

```powershell
# Sinh dữ liệu nhiễu + ground truth (trong container)
docker exec spark-master python3 /opt/app/common/noise.py

# Xem thử một trạm, không ghi file
docker exec spark-master python3 /opt/app/common/noise.py --station ASIA_0001

# Kiểm tra event_time ghi ở micro giây (phải in timestamp[us, tz=UTC] cho cả hai file)
docker exec spark-master python3 -c "import pyarrow.parquet as pq; [print(f, pq.read_schema(f'/opt/app/data/noisy/v1/{f}.parquet').field('event_time').type) for f in ('readings','ground_truth')]"

# Kiểm tra file Parquet đọc được từ venv
python -c "import pandas as pd; r=pd.read_parquet('data/noisy/v1/readings.parquet'); print(r.shape); print(r.dtypes)"

# Kiểm tra JSON Schema hợp lệ
python -c "import json, jsonschema; jsonschema.Draft202012Validator.check_schema(json.load(open('common/schemas/sensor_raw.v1.json', encoding='utf-8'))); print('ok')"

# Producer: thử vào sandbox / chạy thật
python producer/producer.py --topic sandbox --start 2022-01-01 --end 2022-01-03
python producer/producer.py
```

### Grafana

```powershell
# Nạp lại provisioning (datasource, dashboard) sau khi sửa file
docker compose restart grafana

# Xem log liên quan provisioning và lỗi
docker compose logs grafana | Select-String -Pattern "provisioning|datasource|error"
```
## Tóm tắt thay đổi (Grafana Dashboards — Provisioning JSON)
Bổ sung 2 dashboard Grafana tự động nạp qua provisioning trong thư mục **Flood Prediction** (đọc PostgreSQL qua datasource `FloodDB` / user chỉ đọc `grafana_reader`):

1. **`01_flood_monitoring.json` — Flood Monitoring & Early Warning** *(khung thời gian mặc định `2024-06-01` → `2024-12-31` UTC)*:
   - Biến lọc động: `$basin` (Lưu vực), `$station_id` (Trạm theo lưu vực), `$scenario` (Kịch bản dự báo `B` / `A`).
   - 4 KPI tổng quan: Số trạm theo dõi, Số cảnh báo lũ, Số bản ghi cảm biến lỗi (`fault_flag = 1`), Xác suất ngập cao nhất của trạm đang chọn.
   - Bản đồ Geomap OpenStreetMap (50 trạm, tô màu theo xác suất ngập tối đa) + Bảng cảnh báo ngập sớm (`flood_alerts`).
   - Biểu đồ chuỗi thời gian 3 đường: Mực nước thô (`level_raw`) vs. Đã lọc Kalman (`level_filtered`) vs. Dự báo ML (`level_pred`).
   - Biểu đồ Lượng mưa & Xác suất ngập; biểu đồ Kalman Innovation & điểm phát hiện lỗi.
   - Bảng nhật ký cảm biến bất thường (`fault_flag = 1`), hiển thị đầy đủ cột `fault_reason` (`dropout`, `stuck`, `spike`, `drift`).

2. **`02_pipeline_health.json` — Streaming Pipeline Health & Metrics** *(khung thời gian `Last 1 hour`, tự làm mới `5s`)*:
   - 4 KPI tổng quan: Tổng bản ghi `sensor_readings`, `predictions`, `flood_alerts` và độ trễ đầu–cuối trung bình (`ingested_at - sent_at`).
   - Biểu đồ thông lượng (`throughput_rps`), độ trễ micro-batch (`latency_ms`) phân tách theo `stage` (`bronze`/`silver`/`gold`) và bảng chi tiết 50 micro-batch gần nhất từ `pipeline_metrics`.

## Kiểm thử đã thực hiện
- [x] Khởi động lại Grafana (`docker compose restart grafana`), xác nhận tự nạp sạch cả 2 dashboard trong thư mục **Flood Prediction**, không lỗi quyền `grafana_reader`.
- [x] Kiểm chứng end-to-end với dữ liệu thật từ `03_seed_stations.sql`, `producer.py` → `streaming/pipeline.py` (`Bronze + Silver`, topic `sandbox`) và `ml/test_inference_docker.py --write-pg`.

## Lưu ý sau khi pull
- Chạy `docker compose restart grafana` và mở `http://localhost:3000` → **Dashboards → Flood Prediction** để sử dụng ngay.
---

## 10. Xử lý sự cố thường gặp

### Docker và môi trường

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `failed to read .env: unexpected character ... in variable name` | Đặt nội dung YAML (như `ports:`) vào `.env` | `.env` chỉ chứa `TÊN=GIÁ_TRỊ`; cấu hình dịch vụ đặt trong `docker-compose.yml` |
| `error while creating mount source path ... mkdir /run/desktop/mnt/host/e: file exists` | Lỗi Docker Desktop khi dự án nằm ở ổ khác C: | `docker compose down`, `wsl --shutdown`, thoát hẳn rồi mở lại Docker Desktop. Nếu vẫn lỗi, chuyển dự án sang ổ C: |
| Sửa `.env` nhưng container vẫn dùng giá trị cũ | Dùng `restart` thay vì `up -d` | `docker compose up -d` (phải thấy `Recreated`) |
| Port đã bị chiếm khi `up` | Cổng trên máy đang được chương trình khác dùng | Đổi `POSTGRES_HOST_PORT` trong `.env` |
| Container tự tắt, log báo thiếu bộ nhớ | RAM cấp cho Docker không đủ | Tăng `memory` trong `.wslconfig` (mục 6.1) |
| Script `.sh` báo `$'\r': command not found` hoặc `bad interpreter` | File `.sh` có ký tự xuống dòng CRLF của Windows | Trong VS Code bấm **CRLF** ở thanh trạng thái → **LF**, lưu lại. Kiểm tra `.gitattributes` có `*.sh text eol=lf` |
| VS Code vẫn hiện Python 3.14 | Chưa chọn interpreter của venv | `Ctrl+Shift+P` → *Python: Select Interpreter* → `venv\Scripts\python.exe`, mở terminal mới |
| `DtypeWarning: Columns (...) have mixed types` khi đọc CSV gốc bằng pandas | Vài cột không dùng (tọa độ, tên…) có kiểu lẫn lộn | Không ảnh hưởng; đọc với `low_memory=False` và chỉ lấy cột cần (`usecols`) |

### Kafka

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Python trên máy không kết nối được Kafka | Dùng nhầm cổng nội bộ | Từ máy dùng `localhost:9094`; `kafka:9092` chỉ dùng trong Docker |
| `UNKNOWN_TOPIC_OR_PARTITION` | Gõ sai tên topic (đã tắt tự tạo topic) | Kiểm tra tên bằng lệnh `--list` |
| Topic rỗng sau khi bật lại hệ thống | Kafka không có volume, `down` xóa hết bản tin | Gửi lại dữ liệu (ví dụ `python producer\kafka_smoke_test.py` cho `sandbox`) |
| Producer đứng yên hoặc in `[LỖI GỬI] ... Message timed out` | Kafka chưa chạy hoặc chưa healthy | `docker compose ps -a`, chờ `kafka` healthy rồi chạy lại |
| Producer in `[SAI SCHEMA] ...` | Bản tin không khớp `sensor_raw.v1.json` (thiếu trường, sai kiểu, giá trị âm…) | Bản tin đó không được gửi. Kiểm tra dữ liệu nhiễu hoặc hàm `to_message`; schema là nguồn sự thật, chỉ sửa khi đổi CONTRACT mục 3 |
| Producer in `Failed to acquire idempotence PID from broker ... Coordinator load in progress: retrying` | Broker vừa khởi động; bộ phận cấp Producer ID (cần cho `enable.idempotence`) còn đang nạp trạng thái | Không cần xử lý: thư viện tự thử lại. Kiểm tra dòng cuối `Kết thúc: ... lỗi gửi 0` |
| Xóa rồi tạo lại topic nhưng `--list` không thấy topic | Kafka xóa topic không đồng bộ; `docker compose start kafka-init` trả về ngay, chưa tạo xong | Chờ vài giây, tạo tay bằng `kafka-topics.sh --create --if-not-exists ...` (mục 7.5), kiểm tra bằng `kafka-get-offsets.sh` |
| `FileNotFoundError: data/noisy/v1/readings.parquet` | Chưa sinh dữ liệu nhiễu, hoặc chạy Producer không ở thư mục gốc dự án | Chạy `common/noise.py` (mục 7.1); `cd` về thư mục gốc dự án |

### PostgreSQL

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Sửa `01_schema.sql` nhưng bảng không thay đổi | Script khởi tạo chỉ chạy khi volume còn rỗng | Khi chưa có dữ liệu thật: `docker compose down -v` rồi `up -d`; khi đã có dữ liệu: chạy tay bằng `psql` |
| Đổi `POSTGRES_USER` / `POSTGRES_DB` / `POSTGRES_PASSWORD` nhưng không đăng nhập được qua mạng | User, database, mật khẩu chỉ được đặt ở lần khởi tạo đầu | Đổi mật khẩu: `ALTER ROLE ... WITH PASSWORD '...';`. Đổi user/database: `down -v` rồi `up -d` (khi chưa có dữ liệu thật) |
| `docker exec ... psql` không hỏi mật khẩu dù đã đặt | Kết nối từ bên trong container được tin cậy (`trust`) | Hành vi đúng. Kiểm tra mật khẩu bằng kết nối qua mạng (`psql -h postgres`) |
| `psql: warning: extra command-line argument ... ignored`, `unterminated quoted identifier`, `syntax error at end of input` (`LINE 1: ALTER`) | PowerShell 5.1 làm mất dấu `"` lồng trong `'...'`, câu SQL bị cắt | Gõ trong `psql` tương tác, hoặc đưa SQL qua đường ống `"..." \| pg` (mục 9, *PostgreSQL*); đặt tên cột không trùng từ khóa SQL |
| `insert or update on table "sensor_readings" violates foreign key constraint`, hoặc Silver báo `Bảng stations rỗng` | Bảng `stations` chưa có trạm | Nạp `03_seed_stations.sql` (mục 7.5) |
| `permission denied for table ...` khi dùng `grafana_reader` | User chỉ có quyền đọc | Hành vi đúng. Ghi dữ liệu bằng user chủ |
| `role "-d" does not exist` khi chạy `psql -U $env:POSTGRES_USER ...` | PowerShell không đọc `.env`, biến rỗng nên `-U` nhận nhầm chữ `-d` | Dùng biến bên trong container: `docker exec -it postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'` |

### Spark

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Spark lặp lại `Initial job has not accepted any resources` | Một ứng dụng khác (thường là job cũ bị treo) đang giữ hết số nhân của worker | Xem http://localhost:8080: bấm **(kill)** ứng dụng cũ, hoặc `docker compose restart spark-master spark-worker` |
| Job đứng yên, không kết thúc | Script có `input()` nhưng chạy không có `-it` | `Ctrl+C`, dừng ứng dụng như dòng trên, chạy lại với `docker exec -it` |
| Job đọc Kafka chạy xong nhưng không có dữ liệu | Sau `docker compose down`, Kafka đã mất hết bản tin | Gửi lại dữ liệu rồi chạy lại |
| Lỗi tải connector, báo không ghi được vào `/tmp/.ivy2` | Volume `spark_ivy` được tạo trước khi Dockerfile tạo sẵn thư mục, nên thuộc quyền root | `docker compose down`, `docker volume rm floodprediction-bigdata_spark_ivy`, rồi `build` và `up -d` |
| Job streaming không đọc lại dữ liệu cũ dù đặt `startingOffsets = earliest` | Đã có checkpoint, job tiếp tục từ offset đã lưu | Hành vi đúng. Muốn đọc lại thì xóa thư mục checkpoint của job |
| `StreamingQueryException: ... Multiple streaming queries are concurrently using .../_checkpoints/...` | Một lần chạy trước của cùng job chưa dừng (đóng tab terminal thay vì `Ctrl+C`, hoặc chạy lại khi job cũ còn chạy) | `docker compose restart spark-master spark-worker`, kiểm tra http://localhost:8080 không còn ứng dụng, rồi chạy lại ở **một** terminal |
| Sau `docker compose down`, job streaming chạy nhưng thiếu bản tin (hoặc không có lô nào) | Checkpoint còn giữ offset cũ, trong khi topic Kafka mới bắt đầu lại từ offset 0 | Xóa checkpoint của job (`data/lake/_checkpoints/<tên-job>`) rồi chạy lại |
| Số bản tin hợp lệ ở Bronze nhiều hơn dự kiến, có `message_id` trùng | Producer chạy lại cùng khoảng ngày, hoặc lô được xử lý lại | Hành vi đúng: Bronze không loại trùng, Silver mới loại |
| `ChecksumException: Checksum error: .../ml/artifacts/models/...` khi nạp mô hình | Git trên Windows đổi LF→CRLF trong file metadata của mô hình | Thêm `ml/artifacts/** binary` vào `.gitattributes`, rồi `Remove-Item -Recurse -Force ml\artifacts` và `git checkout -- ml/artifacts`. Kiểm tra: `git ls-files --eol <file>` không còn `w/crlf` |
| `OutOfMemoryError: Java heap space` (`executor driver` trên `spark-master`) khi chạy `ml/train_models.py` | Job chạy local trong container 1,5 GB; huấn luyện cần ≥ 4 GB | Huấn luyện trên máy cá nhân (mục 7.3) |
| `WARN FileStreamSource: Listed N file(s) in ... ms` khi chạy pipeline | Silver liệt kê thư mục Bronze mỗi chu kỳ; nhiều file nhỏ, bind mount của Docker Desktop chậm | Cảnh báo hiệu năng, không phải lỗi. Bronze ghi 1 file/lô (`coalesce(1)`); dọn `_sandbox` sau khi thử |
| `ModuleNotFoundError: No module named 'streaming'` (hoặc `'common'`) khi chạy `pipeline.py`, `silver.py` | Python không thấy package ở thư mục gốc | Thêm `-w /opt/app -e PYTHONPATH=/opt/app` vào `docker exec` (mục 7.5) |
| `AssertionError: Thêm --conf spark.sql.shuffle.partitions=10` | Chạy `pipeline.py` thiếu cấu hình | Thêm `--conf spark.sql.shuffle.partitions=10` sau `spark-submit` |
| `TypeError: 'NoneType' object is not callable` trong `foreachBatch` | Hàm tạo handler (`make_batch_handler`) không trả về hàm `handle`: dòng `return handle` bị xóa hoặc bị thụt lề vào trong `handle` | `return handle` phải thụt 4 dấu cách, ngang hàng với `def handle` |
| `WARN ProcessingTimeExecutor: Current batch is falling behind` | Một lô Silver + Gold (~20 s) dài hơn trigger 10 s | Bình thường: Spark gộp dữ liệu tồn thành lô lớn hơn. Muốn hết cảnh báo: `--trigger "20 seconds"` |
| `WARN DAGScheduler: Broadcasting large task binary with size ... MiB` | Mô hình cây (Random Forest/GBT) của Gold đi kèm mỗi task | Cảnh báo hiệu năng, không phải lỗi |
| Dead-letter tăng khi thử pipeline trên `sandbox` | Cảnh báo của Gold gửi vào `sandbox` quay lại Bronze | Hành vi đúng: số dead-letter tăng thêm bằng số cảnh báo |
| Silver không in lô nào dù Bronze vẫn nhận bản tin | Bản tin phát lại có `event_time` ≤ ngày cuối Silver đã xử lý | Hành vi đúng (chống trùng). Muốn lọc lại từ đầu: xóa checkpoint `silver_<topic>` và dữ liệu `sensor_readings` tương ứng |
| `ModuleNotFoundError: No module named 'ml'` khi chạy script `ml/` trong container | Python không thấy package `ml` | Thêm `-w /opt/app -e PYTHONPATH=/opt/app` vào `docker exec` (mục 7.3) |
| `ModuleNotFoundError: No module named 'pandas'` khi chạy script `ml/` trên Windows | Chạy bằng venv của Producer | Chạy trong container (mục 7.3) |

### Grafana

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `pq: password authentication failed for user "grafana_reader"` | Mật khẩu của `grafana_reader` trong database khác `GRAFANA_DB_PASSWORD` mà Grafana dùng | Kiểm tra theo 3 tầng: (1) `docker exec postgres sh -c 'echo ${#GRAFANA_DB_PASSWORD}'` và tương tự với `grafana` phải ra cùng một số khác 0; (2) chạy lại `02_grafana_reader.sh`, thử đăng nhập qua mạng (mục 6.4); (3) `docker compose restart grafana` rồi **Test** lại |
| Script báo `NOTICE: empty string is not a valid password` | Container `postgres` chưa nhận biến `GRAFANA_DB_PASSWORD` | Thêm biến vào `environment` của `postgres`, `docker compose up -d`, chạy lại script |
| Script báo `role "grafana_reader" already exists` | Phiên bản script cũ không idempotent | Dùng bản script có khối `IF NOT EXISTS ... ELSE ALTER ROLE` |
| Không thấy datasource `FloodDB` | File provisioning không nằm trong thư mục được gắn, hoặc sai tên thư mục | Đúng cấu trúc: `infra/grafana/provisioning/datasources/` và `.../dashboards/` (có chữ `s`). Rồi `docker compose restart grafana` |
| Không đăng nhập được Grafana sau khi đổi mật khẩu admin trong `.env` | Tài khoản admin chỉ được đặt ở lần khởi động đầu của volume `grafana_data` | Làm lại Grafana (mục 6.7) |
| Panel trống, "No data" | Khoảng thời gian dashboard không chứa dữ liệu, hoặc thiếu cột `time` | Chọn khoảng thời gian tuyệt đối 2000–2024; đặt `event_time AS "time"`; bấm **Query inspector** để xem SQL thực tế |
| Không sửa được datasource trên giao diện | Datasource provisioning có `editable: false` | Hành vi đúng. Sửa file `datasources/postgres.yaml` |
| Dashboard biến mất sau khi làm lại Grafana | Dashboard chỉ lưu trên giao diện, chưa xuất JSON | Luôn xuất JSON vào `provisioning/dashboards/json/` (mục 7.2) |

---

## 11. Bảo mật, tài nguyên và sao lưu

### 11.1. Bảo mật

- **Không commit `.env`.** Kiểm tra: `git ls-files .env` phải không in ra gì. Nếu lỡ commit: `git rm --cached .env`, commit, và **đổi mọi mật khẩu** (mật khẩu cũ vẫn còn trong lịch sử Git).
- `.env.example` chỉ chứa giá trị mẫu (`change_me`), không chứa mật khẩu thật.
- Mỗi thành phần dùng user có quyền tối thiểu (mục 8, *Tài khoản*).
- Hạn chế của môi trường phát triển (ghi vào báo cáo): kết nối Kafka và PostgreSQL không mã hóa (`PLAINTEXT`, `sslmode: disable`); Kafka 1 broker, không có bản sao dự phòng.

### 11.2. Tài nguyên

Giới hạn RAM theo container (tổng khoảng 6 GB trên 7,6 GB cấp cho Docker):

| Dịch vụ | Giới hạn |
|---|---|
| Kafka | heap 512 MB (~0,7 GB tổng) |
| Kafka UI | 512 MB |
| PostgreSQL | 512 MB |
| Spark master + driver | 1,5 GB |
| Spark worker + executor | 2,5 GB |
| Grafana | 256 MB |

Xem dung lượng đĩa Docker đang dùng: `docker system df -v`. Mọi image, container, volume nằm trong file đĩa ảo của WSL 2 trên **ổ C:**.

### 11.3. Sao lưu và khôi phục PostgreSQL

```powershell
# Sao lưu toàn bộ cấu trúc + dữ liệu ra file
docker exec postgres pg_dump -U <POSTGRES_USER> -d <POSTGRES_DB> > backup.sql

# Khôi phục vào database (đang trống)
Get-Content backup.sql | docker exec -i postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB>
```

Sao lưu trước khi chạy `docker compose down -v` hoặc trước các thay đổi lớn. Không commit file sao lưu.

Trên PowerShell 5.1, dấu `>` ghi file ở mã hóa UTF-16, nên file sao lưu tiếng Việt có thể lỗi khi khôi phục bằng công cụ khác. Cách an toàn hơn là ghi file bên trong container rồi chép ra (`pg_dump ... -f /tmp/<file>.sql` rồi `docker cp`), như ở mục 7.6, bước F.

---

## 12. Quy ước làm việc nhóm

- **Thay đổi giao diện dữ liệu** (trường bản tin, bảng, topic): cập nhật `CONTRACT.md`, tăng phiên bản, ghi vào lịch sử thay đổi và báo cả nhóm **trước khi** sửa code.
- **Không commit:** `.env`, `venv/`, `data/` (trừ các file `.gitkeep`), file sao lưu. Kiểm tra bằng `git status` trước mỗi lần commit.
- **Mỗi bước/tính năng một nhánh Git** tạo từ `main` mới nhất; merge vào `main` qua Pull Request.
- **Mỗi thành viên làm trong thư mục của mình** (`streaming/`, `notebooks/`, `ml/`); code dùng chung đặt ở `common/`.
- **Không gửi dữ liệu thử vào `sensor-raw` hay `flood-alerts`**; dùng topic `sandbox`.
- **Thời gian luôn theo UTC**, giá trị thiếu luôn là `null`, seed ngẫu nhiên là `42`.
- **Phiên bản cố định:** không dùng tag `latest` cho image Docker; Python 3.11 cho mọi người.
- **Job Spark luôn chạy trong container** (`docker exec spark-master ... spark-submit`), không chạy PySpark từ Python trên Windows. Đường dẫn trong job là đường dẫn trong container (`/opt/app/...`).
- **Mật khẩu không viết trong code:** đọc từ biến môi trường (`os.environ`); mật khẩu chỉ gồm chữ và số.
- **Mỗi job streaming một thư mục checkpoint riêng**; không xóa checkpoint của job thật nếu không chủ động muốn xử lý lại.
- **Tên cột không trùng từ khóa SQL**; cột lấy từ metadata Kafka dùng tiền tố `kafka_`.
- **Trước khi chạy job mới**, xem http://localhost:8080 để chắc không còn ứng dụng cũ bị treo.
- **Pipeline streaming chạy bằng `streaming/pipeline.py`** với `--conf spark.sql.shuffle.partitions=10`; không đổi số này khi còn checkpoint Silver.
- **Cảnh báo chỉ vào `flood-alerts` khi chạy thật** (`--topic sensor-raw`); khi thử, Gold gửi vào `sandbox`.
- **Đổi cột của Bronze thì sửa `BRONZE_DDL` cùng lúc** (Silver đọc Bronze theo schema này).
- **Chạy SQL từ PowerShell** bằng `psql` tương tác hoặc qua đường ống (`"..." | pg`); không lồng dấu `"` trong `'...'`.
- **Dừng job streaming bằng `Ctrl+C`** trong terminal đang chạy, không đóng tab khi job còn chạy. **Sau `docker compose down`, xóa checkpoint** của các job đọc Kafka.
- **Module thư viện không tự tạo SparkSession**; code chạy trên cụm không đặt `master`, `spark.driver.memory`, `spark.sql.*` (nguồn cấu hình duy nhất là `spark-defaults.conf`).
- **`ml/artifacts/` chỉ thay đổi kèm kiểm thử chấp nhận** trên cụm (mục 7.3).
- **Tham số nhiễu chỉ sửa trong `common/noise_config.yaml`**; đổi tham số thì tăng `version` để dữ liệu ghi ra thư mục mới, và ghi rõ phiên bản nhiễu khi báo cáo kết quả.
- **Bản tin gửi vào Kafka phải qua kiểm tra JSON Schema** (`common/schemas/`); đổi schema là đổi CONTRACT.
- **Script `.sh` luôn ở dạng LF**; script khởi tạo viết idempotent (chạy lại nhiều lần vẫn an toàn).
- **Dashboard Grafana luôn được xuất JSON** vào `infra/grafana/provisioning/dashboards/json/` và commit; panel chỉ dùng `SELECT`.