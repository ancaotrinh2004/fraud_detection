# Xử lý & Tối ưu Spark (Offline / Batch)

Đường xử lý offline đọc các giao dịch thô mà generator ghi vào MinIO
(`s3a://raw-transactions/offline`, phân vùng Hive theo `event_date`) và tạo ra một bảng Delta
**Bronze** đã làm sạch (`s3a://lakehouse/bronze/raw_transactions`). Điểm mấu chốt của tài liệu
này là **so sánh có/không tối ưu**: mỗi vấn đề chất lượng dữ liệu được xử lý bằng một kỹ thuật
Spark cụ thể, và ta đo được sự khác biệt bằng chính log của job.

## Tổng quan

Bốn job hiện thực cùng một tác vụ ingest theo các mức tối ưu khác nhau, nên hiệu quả của mỗi
kỹ thuật có thể đối chiếu trực tiếp:

| Job | Module | Mục đích |
|-----|--------|----------|
| Baseline | `processing.spark_jobs.raw_to_bronze_baseline` | Ingest ngây thơ — không tối ưu (điểm so sánh). |
| Optimized | `processing.spark_jobs.raw_to_bronze_optimized` | Xử lý skew, high cardinality, schema evolution, duplicates. |
| Validate | `processing.spark_jobs.bronze_validate` | Stage validate của DP1 (cổng expectations). |
| Optimize | `processing.spark_jobs.optimize_lakehouse` | Delta compaction + Z-order. |

Mọi job dùng chung một `build_spark_session` (`spark_session.py`) cấu hình sẵn cho **Delta Lake**
và **MinIO/S3A**; khác biệt duy nhất giữa baseline và optimized là các knob tối ưu, nên việc so
sánh gần như chỉ là bật/tắt một cờ.

**Runtime:** Spark 3.5 + Delta 3.2 trên JDK 17. Job chạy trong image `fraud/spark-jobs`
(`deploy/spark/Dockerfile`) đã đóng gói sẵn các Delta jar, nên không có bước fetch Maven lúc chạy
(chạy được offline trên Kind).

Bảng Bronze sau khi ingest là một bảng Delta phân vùng theo ngày, kèm `_delta_log/`, nằm trên
MinIO:

![Bảng Delta Bronze raw_transactions trên MinIO với _delta_log và các partition event_date](./images/data_bronze.png)

## Job baseline

`raw_to_bronze_baseline` cố tình tái hiện các lỗi phổ biến để "nỗi đau" hiện rõ trên Spark UI:

- **Tắt AQE**, giữ mặc định **200 shuffle partitions** → task lệch, không đều.
- `spark.read.parquet` **không có `mergeSchema`** → các cột v2 (`device_type`, `app_version`,
  `channel`) bị âm thầm bỏ vì schema suy ra từ một file bất kỳ → **mất dữ liệu schema evolution**.
- **Không khử trùng** → +2% dòng duplicate được tiêm vào lọt thẳng xuống Bronze.

## Job optimized

Mỗi vấn đề được xử lý bởi một hàm riêng trong `raw_to_bronze_optimized.py`:

- **Skew** — phân phối city bị `Ho_Chi_Minh` (~40%) chi phối, khiến một `groupBy(city)` dồn toàn
  bộ dòng HCMC vào một reduce task. `skew_safe_city_metrics` thêm một **salt** ngẫu nhiên
  (`SALT_BUCKETS=16`) để hot key được tổng hợp một phần trên 16 task rồi cộng lại, kết hợp
  **AQE skew-join** (`spark.sql.adaptive.skewJoin.enabled=true`) và `coalescePartitions`.
- **High cardinality** — `approx_id_cardinality` dùng **`approx_count_distinct`** (HyperLogLog)
  thay cho `countDistinct` chính xác, tránh một shuffle khổng lồ. Bronze chỉ phân vùng theo
  `event_date`, không bao giờ theo id high-cardinality (sẽ sinh ra hàng trăm nghìn partition tí
  hon).
- **Schema evolution** — `read_raw_merge_schema` đọc với **`mergeSchema=true`**, hợp nhất schema
  v1 và v2; partition cũ được null-fill các cột v2 thay vì bị bỏ cột. Lệnh ghi Delta cũng dùng
  `mergeSchema` để schema bảng là union đầy đủ.
- **Duplicates** — `deduplicate` khử trùng theo business key `transaction_id`, loại bỏ +2% dòng
  đã tiêm.

Toàn bộ hiệu quả nằm gọn trong log của stage `ingest_raw_to_bronze`: `raw rows=918000` →
`bronze rows (deduped)=900000`, `removed 18000 duplicate rows`, `approx distinct ids`, danh sách
`top cities (skew-safe)`, và `bronze columns` có đủ các cột v2:

![Log job optimized: dedup 18000 dòng, approx distinct ids, top cities skew-safe, bronze columns đủ cột v2](./images/spark_jobs_02.png)

## Tối ưu lưu trữ lakehouse

Ba tối ưu, theo mức tác động:

1. **Partitioning** theo `event_date` (đều ~5k/ngày), *không* theo id high-cardinality. Query
   theo dải ngày cắt (prune) nguyên partition thay vì quét toàn bảng. Bản optimized còn
   `repartition("event_date")` để mỗi partition ghi thành **một file** — tránh vấn đề small-file
   ngay lúc ghi (đo được: **180 file cho 180 partition**).
2. **Z-Ordering** theo `customer_id` (`optimize_lakehouse`) — gom các customer id gần nhau để read
   lọc theo customer bỏ qua row-group nhờ min/max data-skipping stats của Delta.
3. **Compaction** (`OPTIMIZE`) — gộp file nhỏ thành file ~128 MB. Trên bảng Bronze ghi theo batch
   đây là **no-op** (đã một file mỗi partition: `files 180 -> 180`), tự chứng minh ingest đã tối
   ưu về compaction. Compaction quan trọng cho đường *incremental / streaming*, nơi nhiều file nhỏ
   tích tụ theo thời gian ở mỗi partition.

Stage `validate_bronze` (cổng chất lượng của DP1) đóng vòng lặp bằng cách khẳng định bảng đúng
số dòng, đủ distinct key và không có null key:

![Log validate_bronze: Bronze OK row_count=900000, distinct_transaction_ids=900000, null_keys=0](./images/spark_jobs.png)

Phần tối ưu **data warehouse** (đánh index PostgreSQL trên bảng Gold) được hiện thực cùng DP2 —
xem [`schema_design.md`](schema_design.md).

## Airflow pipeline DP1

`pipelines/dags/dp1_ingest_bronze.py` định nghĩa DAG `dp1_ingest_bronze` với hai stage tuần tự:

```
ingest_raw_to_bronze  >>  validate_bronze
```

Cả hai chạy dưới dạng pod **KubernetesPodOperator** dùng image `fraud/spark-jobs`
(`pipelines/dags/spark_k8s.py`, một factory dùng chung cho DP1/DP2/DP3). Cấu hình nằm **bên trong
Airflow**:

- **Variables** (dùng chung giữa các pipeline): `lakehouse_spark_image`, `raw_transactions_path`,
  `bronze_transactions_path`.
- **Secret**: MinIO credentials lấy từ k8s Secret `minio-credentials` — không bao giờ template vào
  DAG.

![Airflow DAG dp1_ingest_bronze: hai stage ingest_raw_to_bronze → validate_bronze](./images/dp1_ingest.png)

## Cách chạy

```bash
# Env: MinIO endpoint + credentials (tham chiếu qua tên; giá trị lấy từ shell của bạn).
export MINIO_ENDPOINT_URL=http://localhost:9000
export MINIO_ACCESS_KEY=minioadmin MINIO_SECRET_KEY=minioadmin123

# Local (cần extra `spark`: pyspark 3.5 + delta-spark 3.2, JDK 17):
JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
  uv run python -m processing.spark_jobs.raw_to_bronze_baseline
JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
  uv run python -m processing.spark_jobs.raw_to_bronze_optimized
JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
  uv run python -m processing.spark_jobs.optimize_lakehouse

# Hoặc chạy trong container (không cần pyspark local) — xem docs/deploy/spark_jobs.md.
```

Bảng Bronze sau đó xuất hiện trong MinIO tại `lakehouse/bronze/raw_transactions/` kèm một
`_delta_log/`.

---

[← Danh mục tài liệu](README.md)
