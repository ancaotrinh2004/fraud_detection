# Thiết kế Schema — Medallion + Gold Star Schema

Dữ liệu chảy qua ba zone theo kiến trúc **Medallion**, mỗi zone nâng dần độ tin cậy và tính
sẵn dùng: Bronze giữ dữ liệu thô đúng như nguồn ngoài gửi tới, Silver làm sạch/chuẩn hóa, và
Gold mô hình hóa thành **star schema** phục vụ phân tích và tính feature. Tài liệu này mô tả
schema từng bảng, quy ước đặt tên, cơ chế SCD2 cho dimension, và chiến lược đánh index cho data
warehouse.

## Bố cục Medallion

| Zone | Store | Bảng | Định dạng | Prefix |
|------|-------|------|-----------|--------|
| Bronze | MinIO (Delta) | `raw_transactions` | Delta, phân vùng `event_date` | `raw_` |
| Silver | MinIO (Delta) | `stg_transactions` | Delta, phân vùng `event_date` | `stg_` |
| Gold | PostgreSQL | `dim_customer`, `dim_merchant`, `fact_transaction`, `feat_customer_total_orders_90d` | Quan hệ | `dim_/fact_/feat_` |

Luồng: nguồn ngoài thô → **DP1** → Bronze → **DP2** (`bronze_to_silver` → `silver_to_gold`) →
Gold star schema → **DP3** (`offline_features`) → bảng feature. Số dòng đo được ở một lần chạy
đầy đủ:

| Bảng | Số dòng |
|------|---------|
| `raw_transactions` (Bronze) | 900,000 |
| `stg_transactions` (Silver) | 900,000 |
| `dim_customer` | 119,940 |
| `dim_merchant` | 8,000 |
| `fact_transaction` | 900,000 |
| `feat_customer_total_orders_90d` | 117,075 |

## Quy ước đặt tên

- **Bronze/Silver**: prefix `raw_` / `stg_`.
- **Gold**: `dim_` (dimension), `fact_` (fact), `obt_` (one-big-table), `feat_` (feature).
- Cột: `snake_case`. Surrogate key kết thúc bằng `_sk`; natural/business key giữ tên nguồn (ví
  dụ `customer_id`).

## Silver — `stg_transactions`

Giao dịch đã làm sạch và chuẩn hóa (`bronze_to_silver.py`): loại bỏ dòng có `amount` không dương
và dòng thiếu key, cast `amount` sang `decimal(12,2)`, chuẩn hóa domain chuỗi (`currency` viết
hoa, `payment_method` / `merchant_category` viết thường), và thêm cột lineage `silver_ts` /
`silver_job`. Vẫn phân vùng theo `event_date` để đọc theo dải ngày rẻ.

## Gold — star schema

### Dimension với SCD2 (`silver_to_gold.py`)

Cả hai dimension đều mang các cột theo dõi lịch sử **SCD2** — `valid_from_ts`, `valid_to_ts`,
`is_current`:

- **`dim_customer`**: `customer_sk` (surrogate), `customer_id` (natural), `home_city` (city phổ
  biến nhất), `first_txn_date`, `lifetime_txn_count`, `valid_from_ts`, `valid_to_ts`,
  `is_current`.
- **`dim_merchant`**: `merchant_sk`, `merchant_id`, `merchant_category`, `merchant_city`,
  `valid_from_ts`, `valid_to_ts`, `is_current`.

Lần chạy đầu là một **full initial load**: mọi dòng là phiên bản hiện tại (`is_current = true`,
`valid_to_ts = NULL` để mở). Cơ chế **incremental SCD2 merge** (khi một attribute đổi giá trị)
hoạt động như sau: đặt `valid_to_ts = change_ts`, `is_current = false` cho dòng cũ, rồi chèn
phiên bản mới với `customer_sk` mới và `valid_from_ts = change_ts`. Cơ chế này chạy ở các lần
thực thi DP2 sau đó.

### Fact — `fact_transaction`

Fact ở grain một giao dịch: `transaction_id`, `customer_id`, `merchant_id`, `product_id`,
`amount`, `currency`, `payment_method`, `event_timestamp`, `event_date`, `ingest_ts`. Join tới
các dimension qua natural key (`customer_id`, `merchant_id`):

```
   dim_customer (customer_id) 1 ──── * fact_transaction * ──── 1 dim_merchant (merchant_id)
```

Quan hệ dim ↔ fact ↔ feature của toàn bộ zone Gold:

![Sơ đồ quan hệ (ERD) các bảng gold: fact_transaction join dim_customer/dim_merchant, và bảng feature](./images/diagram.png)

### Bảng feature — `feat_customer_total_orders_90d` (DP3)

Tổng hợp trượt 90 ngày theo từng customer (`offline_features.py`), kèm hai cột feature bắt buộc
`event_timestamp` (thời điểm as-of) và `created` (thời điểm materialize): `customer_id`,
`total_orders_90d`, `total_amount_90d`, `event_timestamp`, `created`. Đây chính là bảng mà Feast
đọc làm offline store.

Toàn cảnh schema Gold khi query trực tiếp trong PostgreSQL:

![Dữ liệu các bảng gold trong PostgreSQL](./images/gold_data.png)

## Tối ưu data warehouse — indexing

Sau khi bulk load qua JDBC, các job tạo index (`INDEX_DDL` trong `silver_to_gold.py` /
`offline_features.py`):

| Index | Bảng | Mục đích |
|-------|------|----------|
| `ix_fact_txn_customer` | `fact_transaction (customer_id)` | join/lookup theo customer |
| `ix_fact_txn_merchant` | `fact_transaction (merchant_id)` | join theo merchant |
| `ix_fact_txn_event_date` | `fact_transaction (event_date)` | quét theo dải ngày |
| `ix_dim_customer_current` | `dim_customer (customer_id) WHERE is_current` | partial index cho phiên bản hiện tại |
| `ix_dim_merchant_current` | `dim_merchant (merchant_id) WHERE is_current` | partial index cho phiên bản hiện tại |
| `ix_feat_cust_orders_90d_customer` | feature `(customer_id)` | lookup phục vụ online |
| `ix_feat_cust_orders_90d_event_ts` | feature `(event_timestamp)` | đọc point-in-time |

Các **partial index cho phiên bản hiện tại** (`WHERE is_current`) là tối ưu SCD2 quan trọng
nhất: lookup dimension gần như luôn muốn dòng hiện tại, nên partial index chỉ giữ những dòng đó —
vừa nhỏ vừa nhanh.

Có thể kiểm chứng tác động của index bằng `EXPLAIN ANALYZE`: một lookup `customer_id` trên
`fact_transaction` (900k dòng) khi không có index là full sequential scan; khi có
`ix_fact_txn_customer` là index scan chỉ vài mili-giây.

```sql
EXPLAIN ANALYZE SELECT * FROM gold.fact_transaction WHERE customer_id = 'CUST_1';
-- Có index: "Index Scan using ix_fact_txn_customer" (vài ms)
-- Bỏ index rồi chạy lại: "Seq Scan" (quét toàn bảng).
```

## Các pipeline dựng những bảng này

- **DP2** (`dp2_bronze_to_gold`): `bronze_to_silver → silver_to_gold → validate_gold`.

  ![Airflow DAG dp2_bronze_to_gold](./images/dp2.png)

- **DP3** (`dp3_offline_features`): `offline_features → validate_features`.

  ![Airflow DAG dp3_offline_features](./images/dp3.png)

Xem [`spark_optimization.md`](spark_optimization.md) cho chi tiết Spark job và
[`deploy/spark_jobs.md`](deploy/spark_jobs.md) để chạy chúng.

---

[← Danh mục tài liệu](README.md)
