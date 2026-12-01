# Triển khai Kind Cluster

Bootstrap cluster Kubernetes cục bộ chứa mọi component của nền tảng.

## Mục đích

Kind (Kubernetes-in-Docker) cung cấp cluster cục bộ cho toàn bộ nền tảng fraud detection. Hướng
dẫn này tạo cluster `fraud-detection` mà mọi deploy guide khác dùng — nền chạy cho mọi component
Kubernetes của nền tảng.

## Điều kiện tiên quyết

- Docker đang chạy (`docker version` → server truy cập được). Đã kiểm: Docker 29.x.
- `kind` v0.20.0, `kubectl` v1.35.x, `helm` v4.x trên PATH.
- ~4 GB RAM trống và ~15 GB disk cho node image + PVC.
- Không cần secret ở lớp này.

## Cấu hình

- Node image: `kindest/node:v1.27.3` (mặc định của kind v0.20.0).
- Topology: 1 control-plane + 1 worker (giữ dấu chân trên laptop nhỏ mà vẫn tập luyện kube-proxy
  đa node).
- Ánh xạ host port (`deploy/kind/cluster.yaml`) expose các data service ra localhost để generator
  cục bộ và DBeaver kết nối không cần port-forward:

  | localhost | NodePort | Service |
  |-----------|----------|---------|
  | 9000 | 30900 | MinIO S3 API |
  | 9001 | 30901 | MinIO console |
  | 5432 | 30432 | PostgreSQL |

## Các bước triển khai

**Bước 1 — Tạo cluster.** Lệnh này đọc topology + host port mapping từ file config và pull node
image ở lần chạy đầu:
```bash
kind create cluster --config deploy/kind/cluster.yaml
```

**Bước 2 — Xác nhận kubectl context.** Trỏ `kubectl` vào cluster vừa tạo:
```bash
kubectl config use-context kind-fraud-detection
```

## Kiểm tra

```bash
kind get clusters
# Mong đợi: fraud-detection

kubectl get nodes
# Mong đợi:
# fraud-detection-control-plane   Ready   control-plane
# fraud-detection-worker          Ready   <none>
```

## Gỡ cài đặt và rollback

```bash
kind delete cluster --name fraud-detection
```

## Xử lý sự cố

- **VIP của Service trả "connection refused" sau khi reboot host** — trên máy dual-boot này
  kube-proxy có thể bị stale. Restart nó trên mọi node:
  `kubectl -n kube-system rollout restart daemonset/kube-proxy`.
- **Clock skew sau dual-boot** — nếu pod hoạt động sai sau reboot, kiểm tra giờ node trước
  (`docker exec fraud-detection-control-plane date`) rồi mới debug sâu.
- **Host port đã bị chiếm (9000/9001/5432)** — dừng service cục bộ đang xung đột hoặc đổi
  `hostPort` trong `deploy/kind/cluster.yaml` rồi tạo lại.

---

[← Danh mục tài liệu](../README.md)
