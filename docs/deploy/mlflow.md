# Triển khai MLflow (Tracking + Model Registry)

Hướng dẫn triển khai MLflow từ đầu trên cluster Kind.

## Mục đích

MLflow là **experiment tracking server + model registry** cho phía ML của nền tảng. Nó lưu:

- **Runs / params / metrics** cho mọi training job (notebook và Kubeflow pipeline log vào đây).
- **Registered models** — model đăng ký `fraud-xgboost` và các version của nó, promote qua các stage
  (None → Staging → Production).

Nó chạy ở chế độ **proxied-artifacts**: server giữ credential MinIO và expose artifact qua scheme
`mlflow-artifacts:/`, nên client (notebook, KFP train step, inference service) chỉ cần
`MLFLOW_TRACKING_URI` — không bao giờ cần key MinIO. Xem `ml/register_model.py` cho ví dụ client.

| Mối quan tâm | Backend |
|--------------|---------|
| Metadata store (runs, registry) | PostgreSQL DB `mlflow` trên Postgres nền tảng (`data-platform`) |
| Artifact store | Bucket MinIO `mlflow` (`data-platform`), phục vụ proxied |

## Điều kiện tiên quyết

- Cluster Kind đang chạy:
  ```bash
  kind get clusters      # → fraud-detection
  ```
- Namespace `ml-serving` tồn tại (`kubectl create namespace ml-serving`).
- **Postgres nền tảng** đã deploy trong `data-platform` (xem [`postgres.md`](postgres.md)) — user
  `fraud`, truy cập tại `postgres.data-platform.svc.cluster.local:5432`.
- **MinIO** đã deploy trong `data-platform` (xem [`minio.md`](minio.md)) — truy cập tại
  `minio.data-platform.svc.cluster.local:9000`.
- Công cụ: `docker`, `kind`, `kubectl`.
- Secret cần: **`mlflow-credentials`** (k8s Secret trong `ml-serving`) với key `BACKEND_STORE_URI`,
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`. Tạo mệnh lệnh ở Bước 4.3 — giá trị KHÔNG BAO GIỜ nằm
  trong file repo.

## Cấu hình

- **Image**: `fraud/mlflow:0.1.0` — build cục bộ từ `deploy/mlflow/Dockerfile` (multi-stage
  `python:3.11-slim`, MLflow **3.14.0** + `psycopg2-binary` + `boto3`; ghim trong
  `deploy/mlflow/requirements.txt`). Image cuối ≈ **989 MB** (stage builder bị bỏ; runtime chỉ giữ
  venv + `libpq5`).
- **Manifest**: `deploy/mlflow/mlflow.yaml` (Deployment + ClusterIP Service).
- **Args của server** (`deploy/mlflow/mlflow.yaml`):
  ```
  mlflow server --host=0.0.0.0 --port=5000
    --backend-store-uri=$(BACKEND_STORE_URI)
    --artifacts-destination=s3://mlflow/ --serve-artifacts
    --workers=1 --allowed-hosts=*
  ```
  - `--serve-artifacts` + `--artifacts-destination=s3://mlflow/` → proxied artifacts (chỉ creds
    MinIO phía server).
  - `--workers=1` → MLflow 3.x mặc định 4 uvicorn worker (~350 MB mỗi cái); một worker là dư cho
    môi trường cục bộ và tránh OOM trên host chật RAM này.
  - `--allowed-hosts=*` → middleware bảo mật host-header của MLflow 3.x mặc định chỉ localhost và từ
    chối Host header pod-IP của kubelet probe; cho phép mọi host chấp nhận được trên Kind dev
    in-cluster (không ingress public).
- **Resource**: requests `cpu=100m / memory=512Mi`; limits `cpu=1 / memory=2Gi`. Limit 2Gi là cố ý —
  một worker MLflow 3.14 tăng vọt lúc import + alembic migration và bị **OOMKilled ở 1.5Gi**, nhất
  là khi một replica cũ chồng lấn trong rolling restart.
- **Probe**: `/health` readiness + liveness với `timeoutSeconds=5`, `failureThreshold=6`, liveness
  `initialDelaySeconds=60`. Mặc định `timeoutSeconds=1` khiến liveness probe timeout ("context
  deadline exceeded") và crash-loop một server khỏe.

## Các bước triển khai

Chạy tuần tự:

```bash
cd /home/anjuly/Desktop/fraud_detection
```

**Bước 4.1 — Database Postgres backend:**
```bash
PG_POD=$(kubectl get pod -n data-platform -l app=postgres -o name | head -1)
kubectl exec -n data-platform "$PG_POD" -- \
  psql -U fraud -tAc "SELECT 1 FROM pg_database WHERE datname='mlflow'" | grep -q 1 \
  || kubectl exec -n data-platform "$PG_POD" -- \
       psql -U fraud -c "CREATE DATABASE mlflow"
```

**Bước 4.2 — Bucket artifact trong MinIO:**
```bash
MINIO_POD=$(kubectl get pod -n data-platform -l app=minio -o name | head -1)
kubectl exec -n data-platform "$MINIO_POD" -- mkdir -p /data/mlflow
```

**Bước 4.3 — Secret credential** (giá trị inject ở đây, KHÔNG vào git):
```bash
kubectl create namespace ml-serving --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic mlflow-credentials -n ml-serving \
  --from-literal=BACKEND_STORE_URI='postgresql://fraud:<PG_PASSWORD>@postgres.data-platform.svc.cluster.local:5432/mlflow' \
  --from-literal=AWS_ACCESS_KEY_ID='<MINIO_ACCESS_KEY>' \
  --from-literal=AWS_SECRET_ACCESS_KEY='<MINIO_SECRET_KEY>'
# Trong môi trường cục bộ này, giá trị là password Postgres nền tảng và root creds MinIO
# (xem docs/deploy/postgres.md và docs/deploy/minio.md).
```

**Bước 4.4 — Build image và load vào Kind:**
```bash
docker build -t fraud/mlflow:0.1.0 deploy/mlflow/
kind load docker-image fraud/mlflow:0.1.0 --name fraud-detection
```

**Bước 4.5 — Apply manifest:**
```bash
kubectl apply -f deploy/mlflow/mlflow.yaml
kubectl rollout status deployment/mlflow -n ml-serving --timeout=180s
```

## Kiểm tra

```bash
kubectl get pods -n ml-serving -l app=mlflow
# Mong đợi: mlflow-xxxxxxxxxx-yyyyy   1/1   Running

# Endpoint health (in-cluster, qua Service):
kubectl run mlflow-healthcheck --rm -i --restart=Never -n ml-serving \
  --image=curlimages/curl:8.11.0 --command -- \
  curl -s -m 8 http://mlflow.ml-serving.svc.cluster.local:5000/health
# Mong đợi: OK
```

Mở UI từ host:

```bash
kubectl port-forward -n ml-serving svc/mlflow 5000:5000
# Duyệt http://localhost:5000  → tab Experiments + Models
```

## Gỡ cài đặt và rollback

```bash
# Rollback về revision ReplicaSet trước:
kubectl rollout undo deployment/mlflow -n ml-serving

# Gỡ hoàn toàn (giữ Postgres DB + MinIO bucket = dữ liệu registry):
kubectl delete -f deploy/mlflow/mlflow.yaml
kubectl delete secret mlflow-credentials -n ml-serving

# Để wipe luôn metadata (PHÁ HỦY — xóa mọi run + registered model):
#   DROP DATABASE mlflow;  (trên Postgres nền tảng, sau khi scale mlflow về 0)
```

## Xử lý sự cố

- **CrashLoopBackOff với log sạch (`Uvicorn running`) nhưng probe "connection refused" / "context
  deadline exceeded"** → timeout 1s mặc định của liveness probe giết một `/health` khỏe-nhưng-chậm.
  Fix: `timeoutSeconds: 5`, `failureThreshold: 6` (đã có trong manifest).
- **OOMKilled (exit 137)** → worker MLflow 3.14 vượt memory limit lúc startup/alembic, tệ hơn khi
  một replica cũ chồng lấn trong rolling restart. Fix: limit `memory: 2Gi` và `--workers=1`.
- **`Got unexpected extra argument (server)`** → image cũ có `ENTRYPOINT ["mlflow","server",...]`
  baked. Fix: manifest set `command: ["mlflow"]` tường minh, và `ENTRYPOINT` của Dockerfile chỉ là
  `["mlflow"]`. Rebuild `--no-cache` nếu nghi ngờ.
- **Client 404 trên `/api/2.0/mlflow/logged-models`** → lệch major MLflow client/server. Giữ
  `deploy/mlflow/requirements.txt` (server) và `mlflow` của client (ví dụ `ml/pyproject.toml`) cùng
  **version 3.x** (3.14.0).
- **`DROP DATABASE mlflow` bị chặn "being accessed by other users"** → scale Deployment về 0, chờ pod
  terminate, rồi `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='mlflow'`.
- **Sau khi reboot host pod restart ("Pod sandbox changed")** → máy dual-boot này có thể lệch giờ
  RTC; xác minh giờ node trước (`docker exec fraud-detection-worker date -u` vs `date -u`). Nếu VIP
  của Service trả "connection refused", restart kube-proxy trên mọi node (xem [`kind.md`](kind.md)).

---

[← Danh mục tài liệu](../README.md)
