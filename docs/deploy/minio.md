# Triển khai MinIO

Object storage tương thích S3: nguồn ngoài thô và store của lakehouse.

## Mục đích

MinIO đóng hai vai trò trong lớp dữ liệu:

- **Hệ thống nguồn ngoài** mà data generator ghi giao dịch thô vào, mô phỏng hệ thống của "phòng
  ban khác" để tầng ingest coi như nguồn bên thứ ba ("store generated data externally").
- **Store backing của lakehouse** cho các bảng Delta Bronze/Silver/Gold mà Spark job đọc và ghi.

## Điều kiện tiên quyết

- Cluster Kind đang chạy (`kind get clusters` → `fraud-detection`). Xem [kind.md](kind.md).
- Namespace: `data-platform` (tạo trong Bước 1).
- Công cụ: `kubectl`, `docker`, `kind`.
- Secret: `minio-credentials` (key `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`) tạo mệnh lệnh ở
  Bước 3. **Giá trị không bao giờ commit** — default local-dev là `minioadmin` / `minioadmin123`;
  override bằng env `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.

## Cấu hình

- Image: `minio/minio:RELEASE.2024-06-13T22-53-53Z` (ghim, preload vào Kind bằng
  `kind load docker-image` để tránh giới hạn pull của Docker Hub).
- Manifest: `deploy/minio/minio.yaml` — PVC (10Gi), Deployment (strategy `Recreate`: một volume
  RWO), ClusterIP `Service` (in-cluster), NodePort `Service` (truy cập từ host).
- Resource: requests 100m CPU / 256Mi, limits 1 CPU / 1Gi.
- Health probe chạm `/minio/health/ready` và `/minio/health/live`.

## Các bước triển khai

Đặt biến root credential (dùng env nếu có, ngược lại default local-dev), rồi chạy tuần tự:

```bash
export MINIO_ROOT_USER="${MINIO_ROOT_USER:-minioadmin}"
export MINIO_ROOT_PASSWORD="${MINIO_ROOT_PASSWORD:-minioadmin123}"
IMAGE="minio/minio:RELEASE.2024-06-13T22-53-53Z"
```

**Bước 1 — Tạo namespace** (idempotent):
```bash
kubectl apply -f deploy/kind/namespace_data_platform.yaml
```

**Bước 2 — Preload image vào Kind** để né giới hạn pull của Docker Hub:
```bash
docker pull "$IMAGE"
kind load docker-image "$IMAGE" --name fraud-detection
```

**Bước 3 — Tạo Secret credential** (mệnh lệnh; giá trị không commit). `--dry-run=client -o yaml |
kubectl apply` giúp lệnh idempotent:
```bash
kubectl create secret generic minio-credentials --namespace data-platform \
  --from-literal=MINIO_ROOT_USER="$MINIO_ROOT_USER" \
  --from-literal=MINIO_ROOT_PASSWORD="$MINIO_ROOT_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f -
```

**Bước 4 — Apply workload** (PVC + Deployment + Service):
```bash
kubectl apply -f deploy/minio/minio.yaml
```

**Bước 5 — Chờ sẵn sàng:**
```bash
kubectl -n data-platform rollout status deployment/minio --timeout=180s
# MinIO ready. S3 API: http://localhost:9000  Console: http://localhost:9001
```

## Kiểm tra

```bash
kubectl get pods -n data-platform -l app=minio
# Mong đợi: minio-xxxxxxxxxx-xxxxx   1/1   Running

curl -s -o /dev/null -w "%{http_code}\n" http://localhost:9000/minio/health/live
# Mong đợi: 200
```

Mở console tại http://localhost:9001 (đăng nhập bằng root user/password). Sau lần chạy generator
đầu tiên vào MinIO, bucket `raw-transactions` xuất hiện với các object
`offline/event_date=YYYY-MM-DD/part-0.parquet`.

### Bucket cần thiết

- `raw-transactions` — MinioSink của generator tự tạo.
- `lakehouse` — store của Delta lake; S3A **không** tự tạo bucket, nên tạo một lần trước khi chạy
  Spark job:

  ```bash
  export MINIO_ENDPOINT_URL=http://localhost:9000 \
         MINIO_ACCESS_KEY=minioadmin MINIO_SECRET_KEY=minioadmin123
  uv run python - <<'PY'
  import boto3, os
  s3 = boto3.client("s3", endpoint_url=os.environ["MINIO_ENDPOINT_URL"],
                    aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
                    aws_secret_access_key=os.environ["MINIO_SECRET_KEY"])
  s3.create_bucket(Bucket="lakehouse")
  PY
  ```
![raw transactions](../images/raw_transactions.png)

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/minio/minio.yaml
kubectl delete secret minio-credentials -n data-platform
# PVC (dữ liệu) được giữ mặc định; xóa tường minh để wipe object đã lưu:
kubectl delete pvc minio-data -n data-platform
```

## Xử lý sự cố

- **ImagePullBackOff** — đảm bảo `kind load docker-image` đã chạy (Bước 2). Chạy lại các bước.
- **Console/API không truy cập được trên localhost** — xác nhận host port mapping của Kind tồn tại
  (`deploy/kind/cluster.yaml`) và NodePort service có mặt:
  `kubectl get svc -n data-platform minio-nodeport`.
- **Pod kẹt Pending** — PVC có thể chưa bind; kiểm tra `kubectl get pvc -n data-platform` và
  local-path provisioner.

---

[← Danh mục tài liệu](../README.md)
