# Triển khai Feast Stream Ingest + Materialize

Deploy hai job stream feature-ingest (Flink `transaction_features` → Feast offline/online store)
và DAG materialization của Airflow, tất cả chạy **Feast image** của nền tảng trên cluster Kind.

## Mục đích

Ba job in-cluster, đều từ một image `fraud/feast:0.1.0`:

| Job | Nó làm gì | Vai trò |
|-----|-----------|-----------|
| `feast-stream-offline` (Deployment) | consume `transaction_features` → INSERT vào `gold.feat_customer_txn_window` (offline store) | (1) push stream → OFFLINE |
| `feast-stream-online` (Deployment) | consume `transaction_features` → `FeatureStore.push(ONLINE)` → Redis | (1) push stream → ONLINE |
| `materialize_offline_to_online` (Airflow DAG) | `feast apply` → `feast materialize-incremental` (offline → online) | (2) materialization pipeline |

Xem [feature_store.md](../feature_store.md) cho Feast repo và [redis.md](redis.md) cho online store.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection`; Strimzi Kafka, PostgreSQL, Redis, Airflow đều lên.
- Registry DB `feast` của Feast + feature view đã apply (`feast apply`).
- Namespace `data-platform` (job chạy ở đây để tái dùng Secret `postgres-credentials`; Redis/Kafka
  được tới cross-namespace qua DNS).

## Build & load Feast image

```bash
cd /home/anjuly/Desktop/fraud_detection
# requirements.txt được xuất từ uv project feature_store.
uv --project feature_store export --no-dev --no-hashes --no-emit-project \
  > feature_store/requirements.txt
docker build -f feature_store/Dockerfile -t fraud/feast:0.1.0 .   # ~676 MB
kind load docker-image fraud/feast:0.1.0 --name fraud-detection
```

Image gói Feast SDK (`feast[postgres,redis]` + `psycopg2` + `kafka-python`), `feature_repo/`, và
`stream_ingest.py`.

## Deploy các stream job

```bash
kubectl apply -f deploy/feast_stream/stream_offline.yaml
kubectl apply -f deploy/feast_stream/stream_online.yaml
kubectl get pods -n data-platform -l component=feast-stream-ingest
# Mong đợi: feast-stream-offline / feast-stream-online  1/1 Running
```

Env (cả hai): `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_FEATURES_TOPIC=transaction_features`,
`FEAST_PG_HOST`, `FEAST_REDIS_CONNECTION`, và Secret `postgres-credentials` (`envFrom`).

## Deploy DAG materialize

DAG nằm trong `pipelines/dags/materialize_offline_to_online.py` và được **bake vào Airflow image**
(như DP1/DP2/DP3). Rebuild + reload + restart:

```bash
docker build -f deploy/airflow/Dockerfile -t fraud/airflow:0.2.0 .
kind load docker-image fraud/airflow:0.2.0 --name fraud-detection
kubectl rollout restart statefulset/airflow-scheduler deploy/airflow-webserver -n airflow
# DAG đọc tên image từ Airflow Variable `feast_image` (default fraud/feast:0.1.0).
```

## Kiểm tra

```bash
# Các stream job đang consume (mỗi cái một consumer group, lag hút về 0).
kubectl exec -n kafka fraud-kafka-dual-role-0 -- bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group feast-stream-offline

# Offline store đã đầy (sau khi có dữ liệu stream mới — xem ghi chú retention bên dưới).
kubectl exec -n data-platform deploy/postgres -- env PGPASSWORD=fraud_pass_dev \
  psql -U fraud -d fraud_warehouse -tAc "select count(*) from gold.feat_customer_txn_window"

# Log push online.
kubectl logs -n data-platform deploy/feast-stream-online --tail=5   # -> "pushed 500 rows to online"

# DAG materialize đã đăng ký và chạy xanh.
kubectl exec -n airflow airflow-scheduler-0 -- airflow dags list | grep materialize_offline_to_online
```

Sau khi chạy lại Flink producer, cả hai job hút cạn backlog
`transaction_features` (lag → 0), push **2000** dòng feature windowed mỗi cái — bảng offline = 2000
dòng, online đọc được qua `get_online_features(customer_txn_window_features)`; DAG run
`materialize_offline_to_online` kết thúc **success** (feast_apply → materialize_incremental).

## Ghi chú — Kafka retention (vì sao topic có thể trông rỗng)

`transaction_features` có `retention.ms = 24h`. Nếu không có feature Flink nào được sinh trong ngày
vừa qua, topic rỗng và các stream job idle (hành vi đúng — chúng chờ). Để kiểm tra chúng push,
sinh dữ liệu stream mới:

```bash
kubectl delete job transactions-producer -n flink --ignore-not-found
kubectl apply -f deploy/flink/producer_job.yaml   # -> Flink window -> transaction_features -> job push
```

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/feast_stream/stream_offline.yaml -f deploy/feast_stream/stream_online.yaml
# DAG: pause nó trong Airflow, hoặc rebuild image không kèm file DAG.
```

## Xử lý sự cố

- **Job `Running` nhưng không bao giờ "pushed …".** Topic rỗng (retention) — xem phần ghi chú Kafka retention. Kiểm tra lag
  bằng `kafka-consumer-groups.sh --describe`.
- **`can't open file '/app/stream_ingest.py'`.** Image cũ bị cache dưới tag. Rebuild với `--no-cache`
  và `kind load` lại, rồi `kubectl rollout restart` các deployment.
- **`server does not support SSL`.** psycopg v3 mặc định đòi SSL; lệnh ghi offline dùng psycopg2 vốn
  chịu được, và `feature_store.yaml` set `offline_store.sslmode: disable`.
- **Pod của task DAG biến mất.** Đúng như thiết kế — `is_delete_operator_pod=True` xóa mỗi pod
  KubernetesPodOperator sau khi hoàn tất; kiểm tra trạng thái task trong Airflow UI.

---

[← Danh mục tài liệu](../README.md)
