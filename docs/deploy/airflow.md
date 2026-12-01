# Triển khai Airflow

Deploy Apache Airflow (control plane cho các data pipeline DP1/DP2/DP3) lên cluster Kind cục bộ.

## Mục đích

Airflow là **control plane** điều phối ba data pipeline dựng lakehouse medallion và warehouse Gold:

- `dp1_ingest_bronze` — raw → Bronze (ingest + validate).
- `dp2_bronze_to_gold` — Bronze → Silver → Gold star schema (ingest + validate).
- `dp3_offline_features` — bảng feature offline (ingest + validate).

Mỗi stage DAG chạy một Spark job **dưới dạng pod Kubernetes** qua `KubernetesPodOperator` (image
`fraud/spark-jobs:0.1.0`, xem [spark_jobs.md](spark_jobs.md)). Cấu hình pipeline nằm trong **Airflow
Variables** và credential trong **k8s Secret**, dùng chung giữa các pipeline.

## Điều kiện tiên quyết

- Cluster Kind đang chạy: `kind get clusters` → `fraud-detection`.
- Namespace: `airflow` (tạo bên dưới). Spark job chạy trong `data-platform`.
- Dependency đã deploy: MinIO + PostgreSQL trong `data-platform` (xem [minio.md](minio.md),
  [postgres.md](postgres.md)) và image Spark jobs đã load vào Kind (xem [spark_jobs.md](spark_jobs.md)).
- Công cụ: `docker`, `kind`, `kubectl`, `helm`, `openssl`.
- Helm repo:
  ```bash
  helm repo add apache-airflow https://airflow.apache.org
  helm repo update
  ```
- Secret (theo tên, không bao giờ giá trị):
  - `airflow-webserver-secret` (key `webserver-secret-key`) — tạo bên dưới.
  - `minio-credentials`, `postgres-credentials` trong `data-platform` — đọc bởi các pod Spark job mà
    DAG khởi chạy (đã tạo khi cài MinIO/Postgres).

## Cấu hình

- **Chart:** `apache-airflow/airflow` **1.15.0** (App Version Airflow **2.9.3**). Ghim vào 2.9.x có
  chủ đích — chart 1.16+ ship Airflow 3.x làm hỏng API DAG/provider của 2.x. Khớp base của custom
  image.
- **Custom image:** `fraud/airflow:0.2.0`, build từ `deploy/airflow/Dockerfile`
  (`FROM apache/airflow:2.9.3-python3.11`). Nó bake package `pipelines/` và set `DAGS_FOLDER` +
  `PYTHONPATH` để DAG load mà không cần git-sync (repo không phải git repo trên host này) và không
  cần cài PyPI (base image đã ship `apache-airflow-providers-cncf-kubernetes`).
- **Executor:** `LocalExecutor` — không Celery worker / Redis / Flower (ít pod trên Kind).
- **Metadata DB:** subchart PostgreSQL đi kèm chart (DB Airflow riêng, tách khỏi warehouse). Image
  override thành `bitnamilegacy/postgresql` (xem Xử lý sự cố: Bitnami đã sunset tag gốc).
- **File values:** `deploy/airflow/values.yaml`. Các override chính:
  - `images.airflow.repository/tag = fraud/airflow:0.2.0`, `pullPolicy: IfNotPresent`.
  - `postgresql.image.repository = bitnamilegacy/postgresql`, tag `16.1.0-debian-11-r15`,
    `global.security.allowInsecureImages: true`.
  - `migrateDatabaseJob.useHelmHooks: false` và `createUserJob.useHelmHooks: false` — **bắt buộc**
    khi dùng `helm --wait` để tránh deadlock migration/readiness (xem Xử lý sự cố).
  - `redis.enabled: false`, `flower.enabled: false`, `pgbouncer.enabled: false`,
    `statsd.enabled: false`.
  - Resource request vừa phải (scheduler/webserver 250m/512Mi, triggerer & metadata-postgres
    100m/256Mi).
- **RBAC:** `deploy/airflow/rbac.yaml` — một `Role` trong `data-platform` cấp cho ServiceAccount
  `airflow-scheduler` quyền `pods` create/get/list/watch/delete/patch + `pods/log` get, để
  `KubernetesPodOperator` khởi chạy/theo dõi các pod Spark cross-namespace.
- **Airflow Variables** (bake thành env `AIRFLOW_VAR_*` trong image VÀ set trong metadata DB để hiện
  trên UI): `lakehouse_spark_image`, `raw_transactions_path`, `bronze_transactions_path`,
  `silver_transactions_path`, `gold_schema`.

## Các bước triển khai

```bash
cd /home/anjuly/Desktop/fraud_detection
```

**Bước 1 — Build control-plane image** (bake sẵn DAG), rồi load vào Kind:
```bash
docker build -f deploy/airflow/Dockerfile -t fraud/airflow:0.2.0 .
kind load docker-image fraud/airflow:0.2.0 --name fraud-detection
```

**Bước 2 — Preload image metadata Postgres** (repo Bitnami legacy) vào Kind:
```bash
docker pull bitnamilegacy/postgresql:16.1.0-debian-11-r15
kind load docker-image bitnamilegacy/postgresql:16.1.0-debian-11-r15 --name fraud-detection
```

**Bước 3 — Namespace + webserver secret key + RBAC cross-namespace:**
```bash
kubectl create namespace airflow
kubectl create secret generic airflow-webserver-secret -n airflow \
  --from-literal=webserver-secret-key="$(openssl rand -hex 16)"
kubectl apply -f deploy/airflow/rbac.yaml
```

**Bước 4 — Install / upgrade chart** (`--atomic` tự rollback khi lỗi):
```bash
helm upgrade --install airflow apache-airflow/airflow \
  --version 1.15.0 -n airflow \
  -f deploy/airflow/values.yaml \
  --wait --timeout 12m --atomic
```

**Bước 5 — Đăng ký các Airflow Variable dùng chung** (cũng đã bake vào env image):
```bash
for kv in \
  "lakehouse_spark_image=fraud/spark-jobs:0.1.0" \
  "raw_transactions_path=s3a://raw-transactions/offline" \
  "bronze_transactions_path=s3a://lakehouse/bronze/raw_transactions" \
  "silver_transactions_path=s3a://lakehouse/silver/stg_transactions" \
  "gold_schema=gold"; do
  kubectl exec -n airflow airflow-scheduler-0 -c scheduler -- \
    airflow variables set "${kv%%=*}" "${kv#*=}"
done
```

> Lưu ý: `--atomic` hiển thị cho một lần redeploy sạch. Ở lần bring-up đầu tiên bạn có thể muốn bỏ
> `--atomic` để một pod bị kẹt (ví dụ pull image) có thể được kiểm tra trước khi Helm rollback release.

## Kiểm tra

```bash
# Mọi pod Running/Completed.
kubectl get pods -n airflow
# Mong đợi:
#   airflow-postgresql-0                 1/1   Running
#   airflow-scheduler-0                  2/2   Running
#   airflow-triggerer-0                  2/2   Running
#   airflow-webserver-...                1/1   Running
#   airflow-run-airflow-migrations-...   0/1   Completed
#   airflow-create-user-...              0/1   Completed

helm status airflow -n airflow    # STATUS: deployed

# DAG load không có import error.
kubectl exec -n airflow airflow-scheduler-0 -c scheduler -- airflow dags list
# Mong đợi: dp1_ingest_bronze, dp2_bronze_to_gold, dp3_offline_features
kubectl exec -n airflow airflow-scheduler-0 -c scheduler -- airflow dags list-import-errors
# Mong đợi: No data found

# RBAC KubernetesPodOperator hoạt động (SA scheduler quản lý pod trong data-platform).
kubectl auth can-i create pods -n data-platform \
  --as=system:serviceaccount:airflow:airflow-scheduler   # -> yes

# Mở UI.
kubectl port-forward svc/airflow-webserver 8080:8080 -n airflow
# Duyệt http://localhost:8080  (login admin / admin)
```

![dp1](../images/dp1_ingest.png)
![dp2](../images/dp2.png)
![dp3](../images/dp3.png)
## Gỡ cài đặt và rollback

```bash
# Rollback về revision tốt trước đó.
helm history airflow -n airflow
helm rollback airflow <REVISION> -n airflow

# Gỡ hoàn toàn (giữ PVC trừ khi xóa tường minh).
helm uninstall airflow -n airflow
kubectl delete pvc --all -n airflow          # wipe metadata DB
kubectl delete -f deploy/airflow/rbac.yaml
kubectl delete namespace airflow
```

## Xử lý sự cố

- **`bitnami/postgresql:16.1.0-debian-11-r15: not found` (ImagePullBackOff).** Bitnami đã gỡ các
  tag Docker Hub gốc; giờ chúng nằm dưới repo `bitnamilegacy`. File values trỏ subchart tới đó và set
  `global.security.allowInsecureImages: true`. Preload image bằng `kind load` (Bước 2). Nếu
  StatefulSet giữ pod cũ bị kẹt, xóa nó một lần để nó được tạo lại với image mới:
  `kubectl delete pod airflow-postgresql-0 -n airflow`.
- **Scheduler/webserver kẹt `Init:CrashLoopBackOff` ở `wait-for-airflow-migrations`.** Migration DB
  chưa chạy. Với `helm --wait`, các job migration/create-user KHÔNG được là Helm hook
  (`useHelmHooks: false`) — nếu không Helm chờ workload ready trước khi chạy post-install hook, trong
  khi workload chờ migration → deadlock. Sau khi sửa, xóa các pod bị backoff để retry ngay thay vì
  đợi hết timer CrashLoopBackOff.
- **DAG không hiện / `ModuleNotFoundError: pipelines`.** Image phải set
  `PYTHONPATH=/opt/airflow/project` và `AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/project/pipelines/dags`,
  và `pipelines/dags/__init__.py` phải tồn tại để `from pipelines.dags.spark_k8s import ...` resolve.
- **Task `KubernetesPodOperator` fail với `forbidden: cannot create pods`.** SA `airflow-scheduler`
  thiếu Role cross-namespace — apply lại `deploy/airflow/rbac.yaml`.
- **Pod hoạt động sai sau khi reboot host (RTC skew dual-boot).** Kiểm tra đồng bộ giờ node trước
  khi debug sâu; restart `kube-proxy` nếu VIP của Service trả "connection refused" (xem ghi chú Kind
  reboot trong memory).

---

[← Danh mục tài liệu](../README.md)
