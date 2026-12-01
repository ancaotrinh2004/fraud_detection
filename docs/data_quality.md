# Data Quality — Great Expectations

Great Expectations (GX) là lớp kiểm định chất lượng dữ liệu ở cấp *governance*: nó validate dữ
liệu lakehouse thật cho từng pipeline (DP1/DP2/DP3), sinh một báo cáo HTML **Data Docs**, và đưa
kết quả đo được vào các assertion / data contract của DataHub (xem
[`datahub_governance.md`](datahub_governance.md)).

## Vì sao dùng GX, và nó khớp vào đâu

Nền tảng có hai lớp validation bổ trợ nhau:

| Lớp | Ở đâu | Mục đích |
|-----|-------|----------|
| **Cổng nhanh trong pipeline** | `processing/spark_jobs/*_validate.py`, chạy như các Airflow task `validate_*` của DP1/DP2/DP3 | Fail pipeline ngay lập tức (trong Spark) nếu có dữ liệu xấu — chặn lan truyền. |
| **Validation cấp governance** | `data_quality/` (Great Expectations), tài liệu này | Expectation phong phú, có tên + báo cáo HTML; kết quả trở thành **assertion / data contract** của DataHub. |

GX chạy **cục bộ qua `uv`** (Python 3.11), không cần Spark/JVM:

- Bảng Delta **Bronze** đọc thẳng từ MinIO bằng delta-rs (`deltalake`).
- Các bảng star-schema **Gold** + **feature** đọc từ PostgreSQL bằng SQLAlchemy.

Mỗi GX expectation được gắn cùng `assertion_key` với một assertion trong
`governance/platform_model.py`, nên `governance/datahub_ingest.py` publish pass/fail + giá trị
quan sát **do GX đo** lên DataHub (tag `validated_by: great_expectations`) thay vì số hard-code.

## Package

```
data_quality/
  sources.py          # load Bronze (delta-rs) + Gold/feature (SQLAlchemy) vào pandas
  suites.py           # các GX expectation theo từng pipeline, tag assertion_key
  run_checkpoints.py  # chạy checkpoint -> Data Docs + gx_results.json
  gx_results.json     # kết quả đo được (được DataHub emitter tiêu thụ)
  gx/                 # thư mục project GX (tạo lại mỗi lần chạy; không phải nguồn sự thật)
```

## Các expectation

| Pipeline | Dataset | Expectations |
|----------|---------|--------------|
| **DP1** | `bronze.raw_transactions` (Delta/MinIO) | row count ≥ 1; `transaction_id` unique; `transaction_id` / `event_date` not null; tồn tại cột `device_type` / `app_version` / `channel` |
| **DP2** | `fact_transaction` + `dim_customer` (Postgres) | fact row count ≥ 1; `transaction_id` unique; toàn vẹn tham chiếu customer & merchant; mỗi `customer_id` chỉ một dòng `is_current` |
| **DP3** | `feat_customer_total_orders_90d` (Postgres) | row count ≥ 1; một dòng mỗi `customer_id`; `event_timestamp` / `created` not null; `min(total_orders_90d) ≥ 1`; `min(total_amount_90d) ≥ 0` |

Các kiểm tra chéo bảng (referential integrity, SCD2 single-current) được biểu diễn thành GX
expectation trên một bảng đơn qua cột suy ra / frame đã lọc, nên **mọi** kiểm tra đều là một GX
validation thật — không có tính toán bên lề.

## Cách chạy

Điều kiện: MinIO (`localhost:9000`) và PostgreSQL (`localhost:5432`) truy cập được qua NodePort
mapping của Kind; đã cài extra `quality` (`uv sync --extra quality`). Credential đọc tự động từ
`.env`.

```bash
# Chạy suite của cả ba pipeline (hoặc một với --pipeline dp2_bronze_to_gold).
uv run python -m data_quality.run_checkpoints
# -> Data Docs publish tại docs/data_quality/data_docs/index.html
# -> Ghi 14 assertion result vào gx_results.json  (Assertions passing: 14/14)

# Publish kết quả GX đo được lên DataHub:
kubectl port-forward -n datahub svc/datahub-datahub-gms 8080:8080 &
DATAHUB_GMS_URL=http://localhost:8080 uv run python -m governance.datahub_ingest
```

Lần chạy tham chiếu: bronze = 900 000, fact = 900 000, feat = 117 075 dòng; **14/14 assertion
PASS**; giá trị quan sát được ghi lại (ví dụ `min(total_orders_90d) = 1`,
`min(total_amount_90d) = 0.27`).

## Data Docs (báo cáo HTML)

Báo cáo được commit tại `docs/data_quality/data_docs/` — mở `index.html` trong trình duyệt. Nó có
một trang **Expectation Suite** và một trang **Validation Result** cho mỗi pipeline, hiển thị từng
expectation cùng trạng thái pass và thống kê.

Trang chủ Data Docs liệt kê Validation Result của cả ba pipeline, tất cả Succeeded:

![Trang chủ Great Expectations Data Docs với các validation result của DP1/DP2/DP3](./images/data_validation.png)

Chi tiết validation của DP1 trên `bronze.raw_transactions` (row count, unique, not-null, columns
exist):

![Validation result DP1 với các expectation PASS](./images/dp1_validation.png)

Validation của DP2 trên star schema Gold (unique + referential integrity):

![Validation result DP2 — phần 1](./images/dp2_validation.png)

![Validation result DP2 — phần 2](./images/dp2_data_validation_02.png)

Validation của DP3 trên bảng feature (grain một dòng/customer, not-null, khoảng giá trị):

![Validation result DP3 trên feat_customer_total_orders_90d](./images/dp3_data_validation.png)

## Trong DataHub

Sau `governance.datahub_ingest`, mỗi assertion trong DataHub mang
`nativeResults.validated_by = great_expectations` và giá trị quan sát từ GX. Tab **Quality**
(Assertions) của dataset và **Data Contract** của nó hiển thị các check pass:

![Tab Quality của fact_transaction trong DataHub với các assertion PASS nguồn great_expectations](./images/datahub_quality.png)

Chi tiết lineage + data contract xem [`datahub_governance.md`](datahub_governance.md).

---

[← Danh mục tài liệu](README.md)
