# Triển khai DataHub (Data Governance)

Deploy DataHub (metadata / lineage / governance) lên cluster Kind cục bộ, tái
dùng Kafka và PostgreSQL của nền tảng.

## Mục đích

DataHub là catalog governance của nền tảng: nó giữ metadata dataset (bronze/silver/gold + bảng
feature), các pipeline (DP1/DP2/DP3), **lineage** của chúng, và **data validation / data contracts**
. Ingest metadata + lineage được ghi trong [datahub_governance.md](../datahub_governance.md).

## Kiến trúc trên cluster này

Để giữ dấu chân nhỏ và tránh các 404 "bitnami sunset" của Docker Hub, DataHub tái dùng hạ tầng nền
tảng thay vì các service đi kèm:

| Dependency của DataHub | Được cung cấp bởi |
|------------------------|-------------------|
| Search + graph         | **OpenSearch** (từ `datahub-prerequisites`, single node) |
| Kafka                  | cluster **Strimzi `fraud-kafka`** |
| SQL metadata store     | **PostgreSQL** trong `data-platform`, database `datahub` |
| Schema registry        | DataHub GMS **INTERNAL** (không cp-schema-registry) |
| Graph service          | impl Elasticsearch (**Neo4j tắt**) |

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy.
- Strimzi Kafka Ready — [kafka_strimzi.md](kafka_strimzi.md).
- PostgreSQL trong `data-platform` Ready — [postgres.md](postgres.md).
- Namespace `datahub`, database `datahub`, và một secret DB-password (tạo bên dưới). Công cụ:
  `kubectl`, `helm`.
- Helm repo:
  ```bash
  helm repo add datahub https://helm.datahubproject.io/
  helm repo update datahub
  ```

## Cấu hình

- **Charts:** `datahub/datahub-prerequisites` **0.3.0** (chỉ OpenSearch) và `datahub/datahub`
  **1.0.3** (app **v1.6.0**).
- **Values:**
  - `deploy/datahub/prerequisites_values.yaml` — `elasticsearch.enabled: false` (image ES 7.x legacy
    crash trên cgroup v2 của host này — xem Xử lý sự cố), `opensearch.enabled: true` ở default của
    chart, mọi thứ khác (kafka, zookeeper, mysql, cp-schema-registry, neo4j) tắt.
  - `deploy/datahub/datahub_values.yaml` — `global.elasticsearch.host: opensearch-cluster-master`,
    `global.kafka.bootstrap.server` = bootstrap Strimzi, `global.kafka.schemaregistry.type:
    INTERNAL`, `global.sql.datasource` → Postgres DB `datahub` (password qua secret
    `datahub-postgres-secret`), `graph_service_impl: elasticsearch`,
    `metadata_service_authentication.enabled: false`. `postgresqlSetupJob` bật / `mysqlSetupJob`
    tắt; standalone MAE/MCE consumer tắt (nhúng trong GMS); Neo4j tắt.
- **Lưu ý:** `global.elasticsearch.useSSL` phải là **chuỗi** `"false"` (schema chart từ chối
  boolean).

## Các bước triển khai

```bash
cd /home/anjuly/Desktop/fraud_detection
```

**Bước 1 — Database + namespace + secret:**
```bash
kubectl exec -n data-platform deploy/postgres -- env PGPASSWORD=fraud_pass_dev \
  psql -U fraud -d fraud_warehouse -c "CREATE DATABASE datahub"
kubectl create namespace datahub
kubectl create secret generic datahub-postgres-secret -n datahub \
  --from-literal=postgres-password=fraud_pass_dev
```

**Bước 2 — Prerequisites (OpenSearch).** Chờ đến khi pod Running (health xanh):
```bash
helm install datahub-prerequisites datahub/datahub-prerequisites \
  --version 0.3.0 -n datahub -f deploy/datahub/prerequisites_values.yaml --timeout 8m
kubectl rollout status statefulset/opensearch-cluster-master -n datahub --timeout=5m
```

**Bước 3 — DataHub core** (GMS + frontend + actions + setup job):
```bash
helm install datahub datahub/datahub \
  --version 1.0.3 -n datahub -f deploy/datahub/datahub_values.yaml --timeout 15m
```

## Kiểm tra

```bash
kubectl get pods -n datahub
# Mong đợi:
#   opensearch-cluster-master-0                 1/1   Running
#   datahub-datahub-gms-...                      1/1   Running
#   datahub-datahub-frontend-...                 1/1   Running
#   datahub-acryl-datahub-actions-...            1/1   Running
#   datahub-system-update-...                    0/1   Completed

# Cluster OpenSearch xanh.
kubectl exec -n datahub opensearch-cluster-master-0 -- curl -s localhost:9200/_cluster/health

# DataHub đã tạo topic của nó trên Strimzi Kafka.
kubectl exec -n kafka fraud-kafka-dual-role-0 -- bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list | grep MetadataChangeLog

# DataHub đã tạo schema trong database Postgres `datahub`.
kubectl exec -n data-platform deploy/postgres -- env PGPASSWORD=fraud_pass_dev \
  psql -U fraud -d datahub -c "\dt"          # -> metadata_aspect_v2

# Mở UI.
kubectl port-forward svc/datahub-datahub-frontend 9002:9002 -n datahub
# Duyệt http://localhost:9002  (login mặc định: datahub / datahub)
```

## Gỡ cài đặt và rollback

```bash
helm uninstall datahub -n datahub
helm uninstall datahub-prerequisites -n datahub
kubectl delete pvc --all -n datahub
kubectl delete namespace datahub
# Tuỳ chọn drop database DataHub:
kubectl exec -n data-platform deploy/postgres -- env PGPASSWORD=fraud_pass_dev \
  psql -U fraud -d fraud_warehouse -c "DROP DATABASE datahub"
```

## Xử lý sự cố

- **`elasticsearch-master-0` CrashLoopBackOff: `NullPointerException ... CgroupInfo.getMountPoint()`.**
  Image ES 7.x legacy không đọc được cgroup **v2** trên host này. Tắt nó (`elasticsearch.enabled:
  false`) và dùng **OpenSearch** mặc định của chart.
- **`values don't meet the schema: /global/elasticsearch/useSSL: got boolean, want string`.** Đặt
  trong ngoặc: `useSSL: "false"`.
- **Helm upgrade fail: `updates to statefulset spec ... are forbidden`.**
  `volumeClaimTemplate`/các field bất biến khác của StatefulSet không đổi được sau khi tạo. Giữ
  persistence/replicas của OpenSearch ở default chart, hoặc xóa StatefulSet + PVC và cài lại.
- **`bitnami/...: not found` nếu bật các service đi kèm.** Giữ `kafka`, `zookeeper`, `mysql`,
  `cp-schema-registry` **tắt** và tái dùng Kafka/Postgres nền tảng (thiết kế của guide này).
- **GMS không Ready.** Boot mất vài phút; kiểm tra `kubectl logs deploy/datahub-datahub-gms -n
  datahub` cho "Service is ready for traffic". Cảnh báo telemetry/MixPanel vô hại.
- **Pod hoạt động sai sau khi reboot host (RTC skew dual-boot).** Kiểm tra đồng bộ giờ node và
  restart `kube-proxy` nếu VIP của Service trả "connection refused".

---

[← Danh mục tài liệu](../README.md)
