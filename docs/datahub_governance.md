# DataHub Governance — Datasets, Lineage & Data Contracts

DataHub là lớp *metadata governance* của nền tảng: nó trả lời câu hỏi "dữ liệu này từ đâu tới, ai
sinh ra nó, và nó có đạt hợp đồng chất lượng không?". Cho mỗi data pipeline (DP1/DP2/DP3), nền
tảng publish lên DataHub **(a)** lineage liên kết pipeline với các bảng liên quan và **(b)** một
bộ data validation + data contract. Bản thân DataHub được deploy theo
[`deploy/datahub.md`](deploy/datahub.md).

## Nội dung mang lại

Tất cả được sinh từ **một model khai báo duy nhất** rồi đẩy lên DataHub GMS qua SDK
`acryl-datahub` — không click-ops, tái lập hoàn toàn.

| Hạng mục | Được cung cấp bởi |
|----------|-------------------|
| DP1 lineage | DataFlow `dp1_ingest_bronze` + các DataJob nối `raw → bronze` |
| DP1 validation + contract | 4 assertion trên `bronze.raw_transactions` + `DataContract dp1_ingest_bronze` |
| DP2 lineage | DataFlow `dp2_bronze_to_gold` nối `bronze → silver → dim/fact` |
| DP2 validation + contract | 5 assertion trên `fact_transaction` / `dim_customer` + `DataContract dp2_bronze_to_gold` |
| DP3 lineage | DataFlow `dp3_offline_features` nối `silver → feat` |
| DP3 validation + contract | 5 assertion trên bảng feature + `DataContract dp3_offline_features` |

## Code

Tất cả nằm trong package `governance/`:

- **`governance/platform_model.py`** — nguồn sự thật duy nhất: các dataset (kèm schema + upstream
  lineage), các pipeline (DAG → stages → dataset I/O), và các assertion mà mỗi stage `validate_*`
  áp đặt. Nó phản chiếu đúng các job thật trong `processing/spark_jobs/` và các DAG trong
  `pipelines/dags/`.
- **`governance/datahub_ingest.py`** — render model đó thành các DataHub aspect (`SchemaMetadata`,
  `UpstreamLineage`, `DataFlowInfo`/`DataJobInfo` + `DataJobInputOutput`, `AssertionInfo` +
  `AssertionRunEvent`, `DataContractProperties` + `DataContractStatus`) và emit qua REST.

Các assertion không bịa ra — mỗi cái ánh xạ 1:1 với một check đã thực hiện bởi validator trong
pipeline:

| Validator (Spark job) | Trở thành assertion DataHub trên |
|-----------------------|----------------------------------|
| `bronze_validate.py`  | `bronze.raw_transactions` (không rỗng, `transaction_id` unique, key not null, có cột schema v2) |
| `gold_validate.py`    | `fact_transaction` (không rỗng, unique, toàn vẹn tham chiếu) + `dim_customer` (mỗi key một dòng `is_current`) |
| `feature_validate.py` | `feat_customer_total_orders_90d` (không rỗng, một dòng mỗi customer, timestamp not null, khoảng giá trị) |

## Đồ thị lineage

```
                DP1                     DP2                              DP3
 raw ──ingest──▶ bronze ──b2s──▶ silver ──s2g──▶ dim_customer  silver ──feat──▶ feat_customer_total_orders_90d
 (s3)  (delta)          (delta)          (delta) ├─▶ dim_merchant
                                                  └─▶ fact_transaction  (postgres)
```

Lineage được publish theo hai cách để cả tab lineage **table** lẫn view **pipeline** đều có dữ liệu:

1. **Cấp dataset** `UpstreamLineage`: `bronze ⇐ raw`, `silver ⇐ bronze`, `dim_*/fact/feat ⇐ silver`.
2. **Cấp pipeline** `DataJobInputOutput`: mỗi Airflow task khai báo dataset nó consume/produce, nên
   mỗi DataFlow (DAG) hiển thị các bảng nó chạm và các stage được nối chuỗi.

Lineage cấp dataset của `fact_transaction` — truy ngược `raw → bronze → silver → fact`:

![Đồ thị lineage của fact_transaction trong DataHub](./images/fact_transaction_lineage.png)

Lineage cấp pipeline của DataFlow `dp1_ingest_bronze` (task `ingest_raw_to_bronze` đọc raw, ghi bronze):

![Lineage của pipeline dp1_ingest_bronze trong DataHub](./images/dp1_lineage.png)

Lineage của bảng feature `feat_customer_total_orders_90d` (silver → feat qua DataJob DP3):

![Lineage của feat_customer_total_orders_90d trong DataHub](./images/feat_customer_total_orders_90d.png)

## Data validation & data contracts

Mỗi assertion được emit kèm một run result (`AssertionRunEvent`) mà pass/fail + giá trị quan sát
đến từ lần chạy **Great Expectations** (`data_quality/gx_results.json`, tag
`validated_by: great_expectations` — xem [`data_quality.md`](data_quality.md)). Ví dụ: row count
`fact_transaction = 900000`, `min(total_orders_90d) = 1`. Nếu GX chưa chạy, emitter fallback về
giá trị khai báo. Dù cách nào, tab **Quality** (Assertions) của dataset cũng hiển thị check xanh.

Các assertion của một pipeline được gom vào một entity **DataContract** gắn với bảng output chính
của pipeline đó (`state: ACTIVE`):

| DataContract | Gắn với | Check data-quality |
|--------------|---------|--------------------|
| `dp1_ingest_bronze`   | `bronze.raw_transactions` | không rỗng, `transaction_id` unique, key not null (+ check schema) |
| `dp2_bronze_to_gold`  | `fact_transaction`        | không rỗng, unique, customer RI, merchant RI, SCD2 single-current |
| `dp3_offline_features`| `feat_..._90d`            | không rỗng, một dòng/customer, timestamp not null, khoảng giá trị |

Assertion PASS trên `bronze.raw_transactions` (tab Quality của DataHub Core):

![Danh sách assertion PASSING trên bronze.raw_transactions](./images/datahub_data_quality_03.png)

Data Contract `dp2_bronze_to_gold` gắn với `fact_transaction`:

![Data Contract dp2 với các assertion trên fact_transaction](./images/datahub_data_contract.png)

Assertion + contract của DP3 trên bảng feature:

![Assertion PASSING và data contract dp3 trên feat_customer_total_orders_90d](./images/datahub_data_quality_02.png)

## Cách chạy ingestion

Điều kiện: DataHub đã deploy & healthy (xem [`deploy/datahub.md`](deploy/datahub.md)), đã cài extra
`governance` (`uv sync --extra governance`).

```bash
# 1. Truy cập GMS từ host (auth của metadata-service tắt -> không cần token).
kubectl port-forward -n datahub svc/datahub-datahub-gms 8080:8080 &

# 2. Xem trước những gì sẽ emit (không ghi).
uv run python -m governance.datahub_ingest --dry-run

# 3. Emit datasets + lineage + assertions + contracts.
export DATAHUB_GMS_URL=http://localhost:8080
uv run python -m governance.datahub_ingest
# -> "Emitted 92 aspects to http://localhost:8080"
```

Chạy lại là **idempotent** — aspect được key theo URN, nên lần chạy thứ hai ghi đè tại chỗ (tiện
sau khi chỉnh schema/assertion).

## Kiểm tra không cần UI

```bash
# Cạnh upstream lineage của fact_transaction (-> silver):
curl -s "http://localhost:8080/relationships?urn=<url-encoded fact urn>&direction=OUTGOING&types=DownstreamOf"

# Các assertion gắn vào fact_transaction:
curl -s "http://localhost:8080/relationships?urn=<fact urn>&direction=INCOMING&types=Asserts"

# Một assertion run result PASS:
curl -s -X POST "http://localhost:8080/aspects?action=getTimeseriesAspectValues" \
  -H 'Content-Type: application/json' \
  -d '{"urn":"urn:li:assertion:dp2_fact_txn_unique","entity":"assertion","aspect":"assertionRunEvent","limit":1}'
# -> result.type = SUCCESS, actualAggValue = 1.0
```

## Ghi chú

- Ingestion chỉ ghi **metadata** lên DataHub; không bao giờ chạm dữ liệu Bronze/Silver/Gold thật.
- `actualAggValue` của assertion là số đếm thật đo từ Gold warehouse, nên tab Quality phản ánh đúng
  lần chạy cuối.
- Không secret trong code: URL GMS đến từ `DATAHUB_GMS_URL`; token chỉ cần khi bật
  `metadata_service_authentication` (ở đây tắt).

---

[← Danh mục tài liệu](README.md)
