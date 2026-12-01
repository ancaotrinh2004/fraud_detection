# Triển khai PostgreSQL

Data warehouse phân tích cho lớp Gold.

## Mục đích

PostgreSQL là **data warehouse** serving cho zone Gold: các bảng dimension (`dim_`, SCD2), fact
(`fact_`), one-big-table (`obt_`) và feature (`feat_`). Đây là nơi áp dụng tối ưu data warehouse
(indexing), là đích load của các data pipeline, và hiện thực phần schema design của zone Gold.

## Điều kiện tiên quyết

- Cluster Kind đang chạy (`kind get clusters` → `fraud-detection`). Xem [kind.md](kind.md).
- Namespace: `data-platform`.
- Công cụ: `kubectl`, `docker`, `kind`.
- Secret: `postgres-credentials` (key `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`) tạo
  mệnh lệnh ở Bước 3. **Giá trị không bao giờ commit** — default local-dev `fraud` /
  `fraud_pass_dev` / `fraud_warehouse`; override qua env.

## Cấu hình

- Image: `postgres:16` (preload vào Kind).
- Manifest: `deploy/postgres/postgres.yaml` — PVC (8Gi), Deployment (`Recreate`),
  `PGDATA=/var/lib/postgresql/data/pgdata`, ClusterIP + NodePort service.
- Resource: requests 100m CPU / 256Mi, limits 1 CPU / 1Gi.
- Readiness/liveness qua `pg_isready`.

## Các bước triển khai

Đặt biến credential (env hoặc default local-dev), rồi chạy tuần tự:

```bash
export POSTGRES_USER="${POSTGRES_USER:-fraud}"
export POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-fraud_pass_dev}"
export POSTGRES_DB="${POSTGRES_DB:-fraud_warehouse}"
IMAGE="postgres:16"
```

**Bước 1 — Tạo namespace** (idempotent):
```bash
kubectl apply -f deploy/kind/namespace_data_platform.yaml
```

**Bước 2 — Preload image vào Kind:**
```bash
docker pull "$IMAGE"
kind load docker-image "$IMAGE" --name fraud-detection
```

**Bước 3 — Tạo Secret credential** (mệnh lệnh, idempotent nhờ dry-run | apply):
```bash
kubectl create secret generic postgres-credentials --namespace data-platform \
  --from-literal=POSTGRES_USER="$POSTGRES_USER" \
  --from-literal=POSTGRES_PASSWORD="$POSTGRES_PASSWORD" \
  --from-literal=POSTGRES_DB="$POSTGRES_DB" \
  --dry-run=client -o yaml | kubectl apply -f -
```

**Bước 4 — Apply workload:**
```bash
kubectl apply -f deploy/postgres/postgres.yaml
```

**Bước 5 — Chờ sẵn sàng:**
```bash
kubectl -n data-platform rollout status deployment/postgres --timeout=180s
# PostgreSQL ready on localhost:5432 (db=fraud_warehouse, user=fraud)
```

## Kiểm tra

```bash
kubectl get pods -n data-platform -l app=postgres
# Mong đợi: postgres-xxxxxxxxxx-xxxxx   1/1   Running

# Từ host (NodePort 30432 -> localhost:5432):
PGPASSWORD=fraud_pass_dev psql -h localhost -p 5432 -U fraud -d fraud_warehouse -c '\conninfo'
# Mong đợi: "You are connected to database ..." (hoặc kết nối qua DBeaver)
```

![postgresql](../images/postgre.png)
## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/postgres/postgres.yaml
kubectl delete secret postgres-credentials -n data-platform
kubectl delete pvc postgres-data -n data-platform   # wipe dữ liệu warehouse
```

## Xử lý sự cố

- **CrashLoopBackOff lúc khởi động lần đầu** — nếu PVC được tái dùng từ lần cài trước với creds
  khác, `initdb` từ chối thư mục không rỗng. Xóa PVC và deploy lại.
- **`psql` từ host bị từ chối** — xác minh NodePort service và host port mapping của Kind
  (localhost:5432 → NodePort 30432).
- **Connection refused sau khi reboot host** — restart kube-proxy (xem [kind.md](kind.md#xử-lý-sự-cố)).

---

[← Danh mục tài liệu](../README.md)
