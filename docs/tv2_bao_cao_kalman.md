# Báo cáo phần Thành viên 2: Đánh giá dữ liệu, Kalman filter và phát hiện cảm biến hỏng

> Số liệu trong file này lấy từ dữ liệu nhiễu **noise v1** của TV1 (`data/noisy/v1/`, seed 42).
> Chạy lại chuỗi job sẽ ra đúng các con số này. Hình nằm trong `notebooks/figures/`.

---

## 1. Đánh giá tập dữ liệu (Giai đoạn 1)

### 1.1. Làm sạch

Job `streaming/tv2_clean_dataset.py` đọc `station_daily_data_full.csv` bằng PySpark với schema
khai báo tay, đọc được cả bản CSV gốc (`,`, ngày `yyyy-MM-dd`) lẫn bản đã qua Excel
(`;`, ngày `M/d/yyyy`, tọa độ mất dấu thập phân, số thập phân dùng dấu phẩy). Hai bản cho ra
Parquet giống hệt nhau (đã kiểm tra).

| Kiểm tra | Kết quả |
|---|---|
| Số dòng / trạm / ngày mỗi trạm | 456.600 / 50 / 9.132 (01/01/2000 → 31/12/2024) |
| Trùng (trạm, ngày) / null | 0 / 0 |
| Tọa độ | bỏ dấu phân cách rồi chia 10 tới khi \|vĩ độ\| ≤ 90, \|kinh độ\| ≤ 180: `254.401 → 25.4401`, `1.030.756 → 103.0756`; mọi trạm nằm trong khung 5–40°N, 55–125°E |
| Quốc gia | cả 5 trạm Mekong ghi "Vietnam" → Chiang Saen: Thái Lan; Luang Prabang, Vientiane: Lào; Phnom Penh: Campuchia; Chau Doc: Việt Nam. Mae Sam Laep (Salween): Myanmar → Thái Lan |
| Đầu ra | `data/lake/clean/station_daily/` (Parquet, partition theo `basin`), `data/raw/stations_clean.csv` (khớp bảng `stations`) |

### 1.2. Các phát hiện chính (Hình eda_01 – eda_06)

1. **Mất cân bằng lớp:** ngập chiếm 2,17% số ngày, gần như bằng nhau ở mọi lưu vực (1,95–2,47%).
2. **Mùa vụ:** ngập chỉ xảy ra tháng 7–10 (tháng 7–9 ≈ 8%, tháng 10 ≈ 1,3%, các tháng khác 0%).
   `monsoon_season` = 1 đúng tháng 6–10 ở **cả 10 lưu vực**, kể cả Helmand (Afghanistan).
3. **Lượng mưa hai cụm tách rời:** ngày thường ≤ 51 mm, "sự kiện cực đoan" ≥ 80 mm; khoảng 51–80 mm chỉ có
   7 ngày trên 456.600. Mưa > 60 mm → 100% ngập; ≤ 28 mm → 0%.
4. **Mực nước gần như là hàm của mưa cùng ngày:** tương quan 0,96; tương quan với mực nước hôm trước
   chỉ 0,22 (và ≈ 0 sau khi bỏ mùa vụ). Mực nước có lúc tới 204,7 m.
5. **Rò rỉ nhãn:** `severity_level = Extreme` ⇔ ngập (9.889/9.889 ngày ngập; chỉ 32 ngày Extreme không ngập);
   `flood_risk_score` tách hai lớp gần như hoàn toàn. Hai cột này bị loại khỏi đặc trưng.
6. **`data_quality_score`:** phân bố đều 0,88–0,99, giống hệt nhau ở 50 trạm (trung bình 0,935 ± 0,0003).
7. **Tọa độ:** sau khi sửa định dạng vẫn lệch 136–888 km so với vị trí thật (Shanghai lệch ~890 km) → chỉ dùng minh họa.
8. **Không có triều 14,77 ngày:** sau khi bỏ mùa vụ và phần giải thích bởi mưa, biên độ thành phần
   14,77 ngày chỉ 0–7 cm; trạm ven biển (Shanghai, Nanjing, Guangzhou, Bangkok, Chau Doc, Rangoon; F trung bình 0,57)
   không khác trạm nội địa (F 0,72); không trạm nào có ý nghĩa sau hiệu chỉnh Bonferroni (p nhỏ nhất 0,06).

**Kết luận:** dữ liệu là dữ liệu **mô phỏng** (10 dấu hiệu, xem bảng cuối notebook 01). Hệ quả: Kalman phải dùng
mưa làm biến điều khiển; kịch bản A gần như chỉ học được mùa vụ; kịch bản B đạt điểm cao một phần vì nhãn
là ngưỡng của mưa và vì giả định dự báo mưa hoàn hảo.

---

## 2. Dữ liệu cảm biến nhiễu (đầu vào cho Kalman)

Dùng dữ liệu **noise v1** do module `common/noise.py` của TV1 sinh ra (CONTRACT mục 5, 5.1, 6.1):
`data/noisy/v1/readings.parquet` (bản tin) và `data/noisy/v1/ground_truth.parquet` (đáp án lỗi).
Khi chạy lại module trên file CSV của nhóm, TV2 thu được đúng các số TV1 ghi trong CONTRACT
(11,66% ngày bất thường; độ lệch chuẩn nhiễu ngày `none` 0,363 m), tức là dữ liệu hai bên giống hệt.

| Loại lỗi | Tham số v1 | % ngày (test) | Số đợt (test) |
|---|---|---|---|
| none | — | 88,4% | — |
| spike | 1% số ngày, ±(3–8) m | 1,0% | 539 |
| missing | 3% số ngày | 3,0% | 1.651 |
| dropout | 1 đợt/trạm/năm, 3–15 ngày | 2,4% | 150 |
| stuck | 1 đợt/trạm/năm, 5–15 ngày | 2,8% | 150 |
| drift | 10/50 trạm, 1 đợt/năm, 30–60 ngày, lệch tới ±(1–2) m | 2,5% | 30 |

**Phản hồi cho TV1 (CONTRACT mục 10, #2):** tham số v1 dùng tốt cho Kalman, không cần sinh v2.
Một lưu ý kỹ thuật: pandas ghi `event_time` ở độ chính xác nano giây, kiểu Spark 3.5 không đọc được
("Illegal Parquet type: INT64 (TIMESTAMP(NANOS,true))"). Job của TV2 đọc vòng qua bằng
`common/spark_utils.read_noisy` (bật `spark.sql.legacy.parquet.nanosAsLong`). Cách sửa gọn ở nguồn:
`to_parquet(..., coerce_timestamps="us", allow_truncated_timestamps=True)` trong `noise.py`;
chế độ `--source noisy` của `ml/train_models.py` cũng gặp lỗi này nếu đọc thẳng bằng Spark.

---

## 3. Kalman filter (Giai đoạn 3)

### 3.1. Mô hình

```
trạng thái : x_t = a·x_{t-1} + b_rain·r_t + b_log·ln(1+r_t) + c_m + w_t ,   w_t ~ N(0, Q_t)
đo đạc     : z_t = x_t + v_t ,                                          v_t ~ N(0, R)
             sqrt(Q_t) = s_m + q_rain·r_t + q_log·ln(1+r_t)              (m = tháng)
```

- **Lượng mưa là biến điều khiển** (đầu vào `B·u_t`), đúng nhận xét trong kế hoạch.
- **c_m (12 hệ số theo tháng):** mực nước tháng 4–5 tăng dù mưa không đổi (dòng chảy nền theo mùa).
  Thiếu thành phần này, innovation bị lệch −0,6…+0,8σ theo mùa và bộ phát hiện drift báo động giả ~23% số ngày.
- **Q thay đổi theo mưa và tháng:** sai số của mô hình ≈ 0,4 m ngày khô nhưng tới hàng chục mét ngày mưa cực
  đoan. Nhờ vậy innovation chuẩn hóa ≈ N(0, 1) ở mọi mức mưa (độ lệch chuẩn 1,04 trên ngày bình thường của test;
  chỉ 0,13% ngày bình thường có |z| > 3,5) → một ngưỡng duy nhất dùng được cho cả ngày khô và ngày lũ.
- **Ước lượng (chỉ train 2000–2018, theo từng trạm, phân tán bằng `applyInPandas`):** mô hình quá trình hiệu chuẩn
  bằng WLS lặp trên chuỗi mực nước lịch sử; R = (1,4826·MAD(số đo − mực nước chuẩn))², không dùng nhãn lỗi.
  Kết quả: a ≈ 0,003 (−0,005…0,014), b_rain ≈ 0,131 m/mm, R ≈ 0,078 m² trung vị (σ đo ≈ 0,28 m; lớn nhất 0,12 m²).

**Nhận xét:** a ≈ 0 nghĩa là mực nước không có quán tính, nên bộ lọc thực chất là phép hợp nhất có trọng số mỗi ngày
giữa dự đoán từ mưa và số đo, với hệ số Kalman K_t = Q_t/(Q_t + R). Giá trị của bộ lọc nằm ở chỗ có một dự đoán
**độc lập với cảm biến**: điền được ngày mất số liệu và nhận ra khi cảm biến nói sai.

### 3.2. Phát hiện cảm biến hỏng

innovation ν_t = z_t − x̂_t|t−1, innovation_z = ν_t / sqrt(P_t|t−1 + R).

| Lỗi | Quy tắc | Xử lý trong bộ lọc |
|---|---|---|
| spike | \|innovation_z\| > 3,5 | bỏ số đo, dùng dự đoán |
| drift | EWMA(innovation_z), λ = 0,12, vượt ±3,5·σ_EWMA (innovation lệch cùng dấu nhiều ngày) | trừ độ lệch ước lượng (EWMA của innovation, m) rồi cập nhật |
| stuck | số đo lặp lại đúng bằng hôm trước (kiểm tra flatline) | bỏ số đo |
| dropout | null ≥ 2 ngày liên tiếp (null lẻ = mất gói, không gắn cờ) | dùng dự đoán |

Ngưỡng chọn theo F1 trên train trong lưới 300 tổ hợp (spike_z × λ × k × số lần lặp), chạy phân tán theo trạm.
Kết quả F1 phẳng quanh điểm chọn (5 tổ hợp tốt nhất đều trong 0,822–0,824) → không nhạy với lựa chọn cụ thể.

### 3.3. RMSE trước / sau lọc (test 2022–2024, so với mực nước thật)

| Loại ngày | Số ngày | Cảm biến thô | Sau Kalman |
|---|---|---|---|
| Tất cả ngày có số đo | 51.845 | 1,835 m | **0,422 m** |
| Tất cả ngày (kể cả ngày null) | 54.800 | — | 0,498 m |
| Bình thường (none) | 48.430 | 0,365 m | 0,328 m |
| Spike | 539 | 4,925 m | 1,577 m |
| Stuck | 1.507 | 10,100 m | 1,202 m |
| Drift | 1.369 | 0,980 m | 0,602 m |
| Missing (điền giá trị) | 1.651 | — | 1,136 m |
| Dropout (điền giá trị) | 1.304 | — | 1,305 m |

Stuck có RMSE thô rất lớn vì một số đợt treo đúng lúc lũ (giá trị treo lệch hàng chục mét so với thực tế).
Train (1,297 → 0,426 m) và val (0,988 → 0,416 m) tương tự. Trạm Phnom Penh (test): 0,890 → 0,392 m.

### 3.4. So sánh các biến thể (test, RMSE m) — Hình kalman_04

| Biến thể | Ngày bình thường | Spike/stuck/drift | Ngày mất số liệu | Ngày có số đo |
|---|---|---|---|---|
| Cảm biến thô | 0,365 | 7,016 | — | 1,835 |
| Cảm biến + điền giá trị trước | 0,365 | 7,016 | 5,808 | 1,835 |
| Kalman random walk, Q = Var(Δx) | 0,365 | 7,015 | 5,802 | 1,835 |
| Kalman random walk, Q = R (làm mượt) | 2,350 | 7,193 | 5,153 | 2,927 |
| Kalman + mưa, Q hằng | 0,355 | 6,781 | 1,213 | 1,774 |
| Kalman + mưa, Q theo mưa + tháng | 0,321 | 6,584 | 1,213 | 1,718 |
| **Kalman đầy đủ (+ phát hiện lỗi)** | 0,328 | **1,084** | **1,213** | **0,422** |

- Random walk không dùng được: Q lớn thì chép nguyên số đo, Q nhỏ thì san phẳng tín hiệu (tệ hơn không lọc, khớp
  thử nghiệm ban đầu 1,8–4,3 m của kế hoạch).
- Lượng mưa làm biến điều khiển giảm sai số ngày mất số liệu từ 5,8 m xuống 1,2 m.
- Bộ phát hiện lỗi giảm sai số trên ngày lỗi từ 6,6 m xuống 1,1 m; đổi lại ngày bình thường tăng 7 mm
  (do 1,0% báo động giả).

### 3.5. Độ nhạy Q, R (validation) — Hình kalman_05

Nhân Q và R với {0,25; 0,5; 1; 2; 4}: RMSE tại tham số ước lượng 0,544 m, tốt nhất trong lưới 0,541 m (Q×1, R×2);
F1 tại tham số ước lượng 0,819, tốt nhất 0,824 (Q×1, R×2). Q lệch ×4 (lên hoặc xuống) làm RMSE tăng lên 0,62–0,82 m
và F1 giảm còn 0,44–0,79; R ít ảnh hưởng vì Q lớn hơn nhiều so với R ở phần lớn các ngày.
→ Tham số ước lượng trên train gần như tối ưu.

### 3.6. Precision / Recall bắt lỗi cảm biến — Hình kalman_06

Dương tính = ngày thuộc spike, stuck, drift, dropout (mất gói lẻ không tính là hỏng).

| Tập | TP | FP | FN | TN | Precision | Recall | F1 | Báo động giả |
|---|---|---|---|---|---|---|---|---|
| train | 23.418 | 3.295 | 6.731 | 313.556 | 0,877 | 0,777 | 0,824 | 1,04% |
| val | 3.611 | 535 | 1.070 | 49.584 | 0,871 | 0,771 | 0,818 | 1,07% |
| test | 3.588 | 523 | 1.131 | 49.558 | **0,873** | **0,760** | **0,813** | 1,04% |

Theo đợt lỗi (test):

| Loại | Số đợt | Đợt phát hiện được | Trễ trung vị | % ngày trong đợt được gắn cờ |
|---|---|---|---|---|
| stuck | 150 | 100% | 0 ngày | 100% |
| dropout | 150 | 100% | 1 ngày | 84,9% |
| spike | 539 | 86,8% | 0 ngày | 86,8% |
| drift | 30 | 96,7% (29/30) | 21 ngày | 34,5% |

- Recall theo ngày bị kéo xuống chủ yếu bởi **drift**: phần đầu của đợt có độ lệch nhỏ hơn nhiễu nên không thể phân biệt.
- **Spike bỏ sót** chủ yếu rơi vào ngày mưa lớn (Q lớn nên gai 3–8 m không nổi bật; sai số tương đối khi đó cũng nhỏ).

### 3.7. Đóng gói cho Spark (TV1 nhúng)

| Chế độ | Cách gọi | Đã kiểm tra |
|---|---|---|
| Batch | `df.groupBy("station_id").applyInPandas(make_batch_fn(cfg), schema=output_schema(df.schema))` | `tv2_kalman_batch.py`, 456.600 dòng ≈ 45 giây (local, 2 nhân) |
| Streaming | `df.groupBy("station_id").applyInPandasWithState(make_stateful_fn(cfg, cols), out_schema, STATE_DDL, "append", "NoTimeout")` | `tv2_kalman_stream.py`: 37 micro-batch, kết quả **trùng từng dòng với batch** (\|Δ\| = 0), kể cả khi dừng giữa chừng rồi chạy tiếp từ checkpoint; bản tin phát lại / trùng bị bỏ qua |

---

## 4. Hạn chế

- Dữ liệu mô phỏng: mực nước không có quán tính, nên lợi ích của Kalman trên ngày bình thường nhỏ (0,365 → 0,328 m).
- Mô hình quá trình hiệu chuẩn trên chuỗi mực nước lịch sử (coi như số liệu trạm chuẩn); R hiệu chuẩn bằng cách so cảm
  biến với số liệu chuẩn trên train. Trong thực tế cần một giai đoạn đo song song với trạm chuẩn để làm việc này.
- Lỗi và tham số lỗi do nhóm tự giả lập (noise v1); Precision/Recall phụ thuộc vào giả định đó.
- Drift chỉ phát hiện được sau ~3 tuần; cảm biến mưa được giả định không lỗi.
- Bộ lọc giả định mỗi ngày có đúng một bản tin (null khi mất gói); nếu thiếu hẳn bản tin của một ngày, bước dự đoán bị bỏ qua.
