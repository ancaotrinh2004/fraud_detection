# Data Generator

Bộ sinh dữ liệu là "nguồn sự thật" giả lập của toàn bộ nền tảng: nó đóng vai hệ thống giao
dịch của một nhà cung cấp thanh toán và phát ra dữ liệu **có sẵn các vấn đề chất lượng như
ngoài đời thực**. Nhờ vậy các tầng phía sau — Spark (batch) và Flink (streaming) — có đối
tượng cụ thể để làm sạch, chuẩn hóa và tối ưu, thay vì xử lý dữ liệu "sạch sẵn" vốn không tồn
tại trong thực tế.

Toàn bộ hành vi được điều khiển bằng **một file YAML duy nhất**, và mỗi lần chạy đều xuất ra
một *data-quality report* (JSON) đo lại chính các vấn đề mà nó vừa tiêm vào — nên mọi con số
trong tài liệu này đều tái lập được.

## Kiến trúc package

| File | Trách nhiệm |
|------|-------------|
| `data_generator/config.py` | Dataclass có kiểu + YAML loader (config-driven). |
| `data_generator/configs/default.yaml` | Config quy mô thật (120k customers, 45k products, 180 ngày). |
| `data_generator/configs/sample.yaml` | Config nhỏ để test / chạy nhanh trong vài giây. |
| `data_generator/problems.py` | Các primitive tái dùng: skew, duplicates, late arrivals, bursts, drift. |
| `data_generator/offline_generator.py` | `OfflineGenerator` — dataset batch lịch sử. |
| `data_generator/streaming_generator.py` | `StreamingGenerator` — luồng sự kiện có thứ tự. |
| `data_generator/sinks/` | Các strategy đầu ra (`local`, `minio`, `kafka`) tạo bởi một factory. |
| `data_generator/quality_report.py` | Tính % skew, distinct counts, các metric null/dup/late/burst/drift. |
| `data_generator/cli.py` | Entry point: `python -m data_generator {offline,streaming,all}`. |

Các sink hiện thực pattern **Strategy** phía sau ABC `Sink`, và được khởi tạo bằng một
**Factory** (`build_sink`). Nhờ đó việc chuyển từ ghi file local sang MinIO hay Kafka chỉ là
đổi một khối cấu hình — không phải sửa code sinh dữ liệu.

## Cấu hình

Không có khối lượng hay tỉ lệ problem nào bị hard-code; tất cả nằm trong YAML:

```yaml
offline:
  days_history: 180
  transactions_per_day: 5000
  high_cardinality: { n_customers: 120000, n_products: 45000, n_merchants: 8000 }
  schema_evolution: { evolution_day: 120, v2_added_columns: [device_type, app_version, channel] }
  duplicates: { rate: 0.02 }
streaming:
  n_events: 200000
  burst: { every_n_events: 20000, burst_multiplier: 8.0, burst_length_events: 2000 }
  late_arrival: { rate: 0.05, min_delay_seconds: 30, max_delay_seconds: 600 }
  duplicates: { rate: 0.015 }
```

Toàn bộ file cấu hình mẫu nằm trong thư mục [`data_generator/configs/`](../data_generator/configs/).

## Cách chạy

```bash
# Chạy nhanh trên config sample (xong trong vài giây)
uv run python -m data_generator all --config data_generator/configs/sample.yaml

# Chạy quy mô thật (~900k dòng offline, 200k sự kiện stream)
uv run python -m data_generator all --config data_generator/configs/default.yaml
```

Đầu ra:

- **Offline** → Parquet phân vùng kiểu Hive tại `generated_data/offline/event_date=YYYY-MM-DD/`.
- **Streaming** → JSONL tại `generated_data/streaming/events.jsonl`.
- **Report** → `generated_data/reports/*.json`.

## Các vấn đề chất lượng dữ liệu — offline

Các con số dưới đây lấy từ một lần chạy config sample; chúng thay đổi theo mỗi lần chạy nhưng
luôn được report đo lại để đối chiếu ([`offline_quality_report.json`](../generated_data/reports/offline_quality_report.json)).

### Skew — lệch phân phối

`city` và `merchant_category` tuân theo phân phối có trọng số nặng. Tỉ lệ city đo được:
**Ho_Chi_Minh 40.5%**, **Ha_Noi 25.3%**, Da_Nang 10.1% — một độ lệch đủ mạnh để một Spark job
ngây thơ bị *straggler* ở vài partition, và là lý do tồn tại của kỹ thuật salting / AQE ở tầng
sau (xem [`spark_optimization.md`](spark_optimization.md)).

### High cardinality — số giá trị phân biệt lớn

Không gian id rất rộng, cộng thêm một `device_id` gần như duy nhất cho mỗi dòng. Distinct count
đo được (sample): `customer_id ≈ 1.8k`, `product_id ≈ 0.8k`, `device_id = số dòng`. Ở quy mô
thật: 120k customers / 45k products — đủ để phá vỡ các phép join/aggregation không được tối ưu.

### Schema evolution — tiến hóa schema

Các partition trước `evolution_day` dùng schema **v1** (11 cột); partition sau dùng **v2** (thêm
`device_type`, `app_version`, `channel`). Vì vậy partition cũ chứa null cho các cột mới — đo được
**6/10 partition thiếu** cột v2 trong lần chạy sample. Đây là bài toán *schema merge* điển hình
mà Delta Lake phải xử lý khi đọc gộp toàn bộ lịch sử.

### Duplicates

Tiêm thêm **+2%** dòng trùng hoàn toàn (cấu hình được). Tỉ lệ duplicate đo được: **~1.96%**
trước dedup; 0% sau khi khử trùng theo `transaction_id` ở tầng Silver.

### Data drift

Bộ sinh có thể tiêm **data drift dần dần** dọc theo cửa sổ lịch sử, điều khiển hoàn toàn bằng
khối `offline.drift`:

```yaml
drift:
  enabled: true
  start_day: 135            # drift bắt đầu từ đây; partition cũ hơn giữ nguyên
  amount_mean_shift: 0.6    # lognormal mean 3.0 -> 3.6 ở ramp đầy (~+80% amount)
  amount_sigma_scale: 1.25  # nới rộng độ phân tán (đuôi nặng hơn) theo thời gian
  drift_category: food_delivery
  category_weight_boost: 25 # trọng số tương đối của category này tăng dần theo thời gian
```

Với mỗi partition từ `start_day` trở đi, một **ramp** tuyến tính trong `[0, 1]`
(`problems.drift_ramp`, đạt 1.0 vào ngày cuối) nhân với hai dịch chuyển:

- **Amount drift** — `amount` lấy từ một lognormal có `mean`/`sigma` bị dịch, nên giao dịch gần
  đây lớn hơn và phân tán hơn.
- **Categorical drift** — tỉ trọng hoạt động của `drift_category` tăng dần theo thời gian.

Đây chính là dịch chuyển dân số (population shift) mà **PSI drift monitor** phải bắt
được: khi các partition muộn nạp vào feature `total_amount_90d`, phân phối của nó rời xa
reference lúc train và PSI tăng. `quality_report` chứng minh điều đó bằng cách so một phần ba
partition sớm nhất với một phần ba muộn nhất (config sample, `start_day: 5` trong 10 ngày):

| Metric | Partition sớm | Partition muộn | Dịch chuyển |
|--------|---------------|----------------|-------------|
| Mean `amount` | 37.67 | 103.63 | **+175%** |
| Std `amount` | 63.61 | 264.45 | đuôi rộng hơn |
| Tỉ trọng `food_delivery` | ~12% | ~17% | categorical drift |

## Các vấn đề chất lượng dữ liệu — streaming

### Burst

Tốc độ phát tăng vọt `burst_multiplier`× theo chu kỳ, mô phỏng giờ cao điểm. Đo được: **đỉnh
384 ev/s so với nền 200 ev/s** (sample) — buộc Flink phải chịu backpressure có kiểm soát.

### Late arrivals — đến trễ / lệch thứ tự

Một tỉ lệ sự kiện có `event_timestamp` sớm hơn `ingest_timestamp` (out-of-order). Tỉ lệ đến trễ
đo được: **5.0%** (sample). Đây là lý do windowing của Flink phải dùng watermark có
`bounded-out-of-orderness` thay vì processing time.

### Duplicates

**+1.5%** sự kiện trùng (cùng `event_id`). Đo được: **~1.48%** (sample).

Ảnh dưới là output khi generator publish luồng sự kiện lên Kafka:

![Generator publish luồng sự kiện lên Kafka topic transactions](./images/publish_data_streaming.png)

## Lưu trữ ở nguồn ngoài (external store)

Dataset offline được ghi vào một **external store giả lập hệ thống nguồn của một phòng ban
khác**, để tầng ingest (DP1) coi nó như dữ liệu bên thứ ba. Config mặc định dùng sink `local`
cho lúc phát triển; chuyển sang MinIO chỉ là đổi khối cấu hình một khi MinIO đã sẵn sàng:

```yaml
sink:
  kind: minio
  options:
    endpoint_url_env: MINIO_ENDPOINT_URL   # bí mật chỉ tham chiếu qua tên env-var
    access_key_env: MINIO_ACCESS_KEY
    secret_key_env: MINIO_SECRET_KEY
    bucket: raw-transactions
    prefix: offline
```

Sau khi ghi, bucket `raw-transactions` trên MinIO chứa các partition `event_date=...` — đúng như
một nguồn dữ liệu ngoài mà pipeline sẽ ingest:

![Bucket raw-transactions trên MinIO với các partition event_date](./images/raw_transactions.png)

## Tóm tắt đặc điểm dữ liệu

| Thuộc tính | Offline | Streaming |
|------------|---------|-----------|
| Khối lượng (default) | ~900k dòng (180 ngày × 5k/ngày) | 200k sự kiện |
| Định dạng | Parquet phân vùng Hive | JSONL / Kafka JSON |
| Phân vùng | `event_date` | không (luồng có thứ tự) |
| Problem tiêm vào | skew, high cardinality, schema evolution, +2% dup, data drift | burst, late arrivals, +1.5% dup |
| External store | MinIO (S3) | Kafka topic |

Bảng label để train model nằm ở `ml/label_generator.py` (`gold.customer_fraud_labels`); xem
[`ml_notebook.md`](ml_notebook.md).

---

[← Danh mục tài liệu](README.md)
