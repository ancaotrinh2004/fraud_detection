# Triển khai Image Spark Jobs

Đóng gói các Spark job offline vào một image mà các Airflow DAG chạy dưới dạng pod.

## Mục đích

Image `fraud/spark-jobs` gói `processing/spark_jobs/` lên trên runtime Spark 3.5 + Delta 3.2. Nó
được dùng bởi các pipeline Airflow DP1/DP2/DP3 (qua `KubernetesPodOperator`) và cũng chạy standalone
được. Nó gánh phần xử lý batch: các Spark job, tối ưu lakehouse, tích hợp Airflow, đóng gói bằng
Dockerfile multi-stage đã tối ưu.

## Điều kiện tiên quyết

- Cluster Kind đang chạy; MinIO đã deploy (xem [minio.md](minio.md)) với dữ liệu thô có mặt trong
  `raw-transactions/offline`.
- Công cụ: `docker`, `kind`, `uv`.
- Secret: `minio-credentials` (đã tạo khi cài MinIO) — job đọc `MINIO_ROOT_USER` /
  `MINIO_ROOT_PASSWORD` từ đó.

## Cấu hình

- Dockerfile: `deploy/spark/Dockerfile` (multi-stage; base `apache/spark:3.5.3-python3`).
- Delta jar (`delta-spark_2.12-3.2.0`, `delta-storage-3.2.0`) được bake vào `/opt/spark/jars` nên
  không có bước fetch Maven `--packages` lúc chạy.
- Python deps: base image đã gói sẵn **pyspark**, nên build chỉ thêm API Python `delta-spark` nhỏ
  với `--no-deps` (không tải lại package pyspark ~400 MB). Không cần `requirements.txt`.
- Đường dẫn lakehouse / tag image là các Airflow **Variable** (`lakehouse_spark_image`,
  `raw_transactions_path`, `bronze_transactions_path`).

## Các bước triển khai

**Bước 1 — Build image**:
```bash
docker build -f deploy/spark/Dockerfile -t fraud/spark-jobs:0.1.0 .
docker images fraud/spark-jobs:0.1.0   # ghi lại kích thước
```

**Bước 2 — Load vào Kind** (node pull IfNotPresent — không bao giờ từ registry):
```bash
kind load docker-image fraud/spark-jobs:0.1.0 --name fraud-detection
```

## Kiểm tra

Chạy ingest optimized như một pod một-lần (giống việc Airflow làm):

```bash
kubectl run spark-bronze --rm -it --restart=Never -n data-platform \
  --image=fraud/spark-jobs:0.1.0 --image-pull-policy=IfNotPresent \
  --env=MINIO_ENDPOINT_URL=http://minio.data-platform.svc.cluster.local:9000 \
  --env=MINIO_ACCESS_KEY=$(kubectl get secret minio-credentials -n data-platform -o jsonpath='{.data.MINIO_ROOT_USER}' | base64 -d) \
  --env=MINIO_SECRET_KEY=$(kubectl get secret minio-credentials -n data-platform -o jsonpath='{.data.MINIO_ROOT_PASSWORD}' | base64 -d) \
  --command -- python3 -m processing.spark_jobs.raw_to_bronze_optimized

# Đuôi log mong đợi:
# [optimized] raw rows=~918000, bronze rows (deduped)=~900000
# [optimized] removed ~18000 duplicate rows
# [optimized] bronze columns: [... device_type, app_version, channel ...]
```

Rồi xác nhận bảng Delta Bronze tồn tại trong MinIO:

```bash
# Trong MinIO console (localhost:9001): bucket `lakehouse` ->
# bronze/raw_transactions/ với _delta_log/ và các partition event_date=...
```

![Spark Job](../images/spark_jobs.png)
![Spark Job](../images/spark_jobs_02.png)

![Dữ liệu Bronze](../images/data_bronze.png)

### Các module job

| Pipeline | Module (thứ tự chạy) |
|----------|----------------------|
| DP1 | `raw_to_bronze_optimized` → `bronze_validate` (baseline: `raw_to_bronze_baseline`; tối ưu lưu trữ: `optimize_lakehouse`) |
| DP2 | `bronze_to_silver` → `silver_to_gold` → `gold_validate` |
| DP3 | `offline_features` → `feature_validate` |

Các stage **gold** (`silver_to_gold`, `gold_validate`, `offline_features`, `feature_validate`) thêm
vào cần connection PostgreSQL — truyền các env này (host từ ClusterIP service, credential từ
`postgres-credentials`):

```bash
  --env=POSTGRES_HOST=postgres.data-platform.svc.cluster.local --env=POSTGRES_PORT=5432 \
  --env=POSTGRES_USER=$(kubectl get secret postgres-credentials -n data-platform -o jsonpath='{.data.POSTGRES_USER}' | base64 -d) \
  --env=POSTGRES_PASSWORD=$(kubectl get secret postgres-credentials -n data-platform -o jsonpath='{.data.POSTGRES_PASSWORD}' | base64 -d) \
  --env=POSTGRES_DB=$(kubectl get secret postgres-credentials -n data-platform -o jsonpath='{.data.POSTGRES_DB}' | base64 -d) \
```

Xác minh star schema Gold trong PostgreSQL:

```bash
POD=$(kubectl get pod -n data-platform -l app=postgres -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n data-platform "$POD" -- bash -c \
  'PGPASSWORD=$POSTGRES_PASSWORD psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt gold.*"'
# Mong đợi: dim_customer, dim_merchant, fact_transaction, feat_customer_total_orders_90d
```

## Gỡ cài đặt và rollback

```bash
# Gỡ image khỏi node Kind bằng cách tạo lại node, hoặc chỉ ghi đè tag ở lần build sau.
# Xóa bảng Bronze:
# (từ một spark pod) spark-sql -e "DROP TABLE delta.\`s3a://lakehouse/bronze/raw_transactions\`"
docker rmi fraud/spark-jobs:0.1.0   # image phía host
```

## Xử lý sự cố

- **`ClassNotFoundException: io.delta...`** — thiếu Delta jar; build lại với build arg
  `DELTA_VERSION`/`SCALA_VERSION` khớp Spark 3.5.
- **`No FileSystem for scheme "s3a"`** — dùng base `apache/spark` (nó gói sẵn S3A client); base
  vanilla cần `hadoop-aws` + `aws-java-sdk-bundle`.
- **`AccessDenied` / connection refused tới MinIO** — trong cluster dùng endpoint ClusterIP
  `http://minio.data-platform.svc.cluster.local:9000`, không phải `localhost`.
- **Fetch Maven fail lúc build (offline)** — các `curl` Delta jar cần mạng một lần lúc build;
  tải trước và `COPY` nếu build air-gapped.

---

[← Danh mục tài liệu](../README.md)
