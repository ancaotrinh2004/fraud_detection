# Triển khai KEDA + HTTP Add-on (autoscaling theo request-rate)

Autoscale hai Web API (feature-retrieval, drift-detection) theo **HTTP request rate** dùng KEDA và
KEDA HTTP Add-on. Tổng quan: [`autoscaling.md`](../autoscaling.md).

## Mục đích

Cài KEDA (operator + metrics adapter) và HTTP Add-on (interceptor + external scaler) để một
`HTTPScaledObject` scale Deployment của mỗi API giữa min và max khi request rate đo được vượt qua
target.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection`; `kubectl` context `kind-fraud-detection`.
- Helm 3, Docker, `kind` CLI.
- Các Deployment + Service target đã chạy trong `ml-serving` (`feature-retrieval-api`,
  `drift-detection-api`).
- Mạng outbound tới chart `ghcr.io`/`kedacore` và `quay.io` (rbac-proxy).

## Các bước triển khai

Đặt biến chung:
```bash
KEDA_NS=keda
KEDA_VERSION=2.15.1
HTTP_ADDON_VERSION=0.8.0
CLUSTER=fraud-detection
# gcr.io sunset: controller của HTTP add-on ship một sidecar kube-rbac-proxy từ registry
# gcr.io/kubebuilder đã ngừng; thay bằng image y hệt từ quay.io/brancz.
RBAC_PROXY_IMAGE=quay.io/brancz/kube-rbac-proxy:v0.13.0
```

**Bước 1 — Thêm helm repo kedacore:**
```bash
helm repo add kedacore https://kedacore.github.io/charts
helm repo update kedacore
```

**Bước 2 — Cài KEDA core** (operator + metrics adapter):
```bash
helm upgrade --install keda kedacore/keda \
  --namespace "$KEDA_NS" --create-namespace \
  --version "$KEDA_VERSION" --wait --timeout 5m
```

**Bước 3 — Cài KEDA HTTP Add-on** (interceptor request-rate + scaler). Dùng `|| true` và KHÔNG
`--wait` vì controller-manager sẽ ImagePullBackOff trên rbac-proxy gcr đã chết cho tới khi ta patch
ở bước sau:
```bash
helm upgrade --install http-add-on kedacore/keda-add-ons-http \
  --namespace "$KEDA_NS" --version "$HTTP_ADDON_VERSION" --timeout 5m || true
```

**Bước 4 — Thay sidecar kube-rbac-proxy (fix gcr sunset) và chờ.** Controller ship sidecar
`gcr.io/kubebuilder/kube-rbac-proxy:v0.13.0` (đã bị gỡ khỏi gcr) → pod treo ở `1/2
ImagePullBackOff`. Thay bằng `quay.io/brancz/kube-rbac-proxy:v0.13.0`, kind-load nó, và patch
controller:
```bash
docker pull "$RBAC_PROXY_IMAGE"
kind load docker-image "$RBAC_PROXY_IMAGE" --name "$CLUSTER"
kubectl set image deployment/keda-add-ons-http-controller-manager -n "$KEDA_NS" \
  kube-rbac-proxy="$RBAC_PROXY_IMAGE"
kubectl rollout status deployment/keda-add-ons-http-controller-manager -n "$KEDA_NS" --timeout=180s
```

**Bước 5 — Apply các HTTPScaledObject cho hai API:**
```bash
kubectl apply -f deploy/keda/httpscaledobject_feature_retrieval_api.yaml
kubectl apply -f deploy/keda/httpscaledobject_drift_detection_api.yaml
```

## Scaler được cấu hình thế nào

`HTTPScaledObject` (mỗi API, `deploy/keda/httpscaledobject_*.yaml`):

| Field | Value | Ý nghĩa |
|-------|-------|---------|
| `hosts` | `<app>.keda` | Host header route qua interceptor tới app. |
| `scaleTargetRef` | Deployment + Service `<app>:80` | Scale cái gì + forward về đâu. |
| `replicas.min/max` | `1` / `5` | Biên scale. |
| `scalingMetric.requestRate.targetValue` | `20` | Target req/s mỗi replica. |
| `scalingMetric.requestRate.window` | `10s` | Cửa sổ trung bình. |
| `scaledownPeriod` | `30` | Cooldown trước khi scale xuống. |

KEDA render mỗi `HTTPScaledObject` thành một `ScaledObject` (trigger `external-push`) và một HPA tên
`keda-hpa-<app>`.

## Kiểm tra

```bash
kubectl get pods -n keda                                   # operator, interceptor, external-scaler Running
kubectl get httpscaledobject -n ml-serving                 # cả 2 API, MIN 1 / MAX 5
kubectl get scaledobject -n ml-serving                     # READY=True
kubectl get hpa -n ml-serving | grep keda-hpa              # keda-hpa-feature-retrieval-api / -drift-detection-api
```

## Minh chứng autoscaling dưới tải

```bash
./deploy/keda/loadtest.sh feature-retrieval-api    # rồi: drift-detection-api
```

Nó chạy một load generator in-cluster nhắm vào interceptor (Host header) và in số replica leo 1→5
khi metric request-rate vượt target. Quan sát (2026-07-10): cả hai API scale **2→4→5** ở ~670–780
req/s (target 20), rồi về min sau cooldown.

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/keda/httpscaledobject_feature_retrieval_api.yaml
kubectl delete -f deploy/keda/httpscaledobject_drift_detection_api.yaml
helm uninstall http-add-on -n keda
helm uninstall keda -n keda
```

## Xử lý sự cố

- **controller-manager `1/2 ImagePullBackOff`**: patch rbac-proxy gcr chưa apply — chạy lại bước
  `kubectl set image ... kube-rbac-proxy=quay.io/brancz/kube-rbac-proxy:v0.13.0`.
- **Metric giữ nguyên `0/20` dưới tải**: đừng đẩy tải qua host `port-forward` (một tunnel bóp nghẹt
  rate) — sinh tải in-cluster nhắm `keda-add-ons-http-interceptor-proxy.keda:8080` với
  `Host: <app>.keda` (loadtest.sh).
- **Request 404/503 tại interceptor**: header `Host` phải khớp entry `hosts` của `HTTPScaledObject`
  (`<app>.keda`).
- **Không scale-down**: HPA có cửa sổ stabilization; chờ qua `scaledownPeriod` + downscale
  stabilization mặc định của HPA (~5 phút).

---

[← Danh mục tài liệu](../README.md)
