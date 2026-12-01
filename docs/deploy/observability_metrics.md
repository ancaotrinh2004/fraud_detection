# Triển khai Observability: Metrics (Prometheus + Grafana)

Triển khai nửa metrics của observability stack từ đầu.

## Mục đích

Deploy **kube-prometheus-stack** (Prometheus + Grafana + node-exporter + kube-state-metrics) vào
namespace `observability`. Bao gồm:

- Compute telemetry (CPU / RAM / disk / network) qua Prometheus + Grafana — node-exporter +
  kube-state-metrics.
- Web API metrics (req/s, request count, failures) — qua hai `ServiceMonitor` scrape `/metrics` trên
  Feature Retrieval + Drift Detection API (xem [`observability.md`](../observability.md)).

Grafana là một cửa dashboard duy nhất; Loki (logs) và Jaeger (traces) cắm vào đó — xem
[`observability_logs.md`](observability_logs.md) và [`observability_tracing.md`](observability_tracing.md).

## Điều kiện tiên quyết

- Cluster Kind đang chạy: `kind get clusters` → `fraud-detection`.
- Namespace `observability` (tạo ở Bước 1).
- Công cụ: `kubectl`, `helm` v3, `openssl` (sinh password admin Grafana).
- Hai Web API (`feature-retrieval-api`, `drift-detection-api`) đã deploy trong `ml-serving` với
  build observability (chúng expose `/metrics`).
- Secret: `grafana-admin` (k8s Secret trong `observability`) — tạo lúc cài với password **ngẫu
  nhiên**; giá trị không bao giờ lưu trong git.

## Cấu hình

- Chart: `prometheus-community/kube-prometheus-stack`, version **65.8.1** (prometheus-operator
  v0.77.2 — tương thích cluster Kind k8s v1.27).
- Values: `deploy/observability/kube_prometheus_stack_values.yaml`. Các lựa chọn chính (Kind giới
  hạn tài nguyên — worker node chạy cả nền tảng):
  - `alertmanager.enabled: false` — tắt để tiết kiệm memory.
  - Prometheus `retention: 2d`, requests `cpu 100m / mem 400Mi`, limit `mem 1Gi`, `storageSpec` PVC
    3Gi trên provisioner `local-path` của Kind.
  - `serviceMonitorSelectorNilUsesHelmValues: false` (+ pod/rule/probe/scrapeConfig) để Prometheus
    discover `ServiceMonitor` ở **bất kỳ** namespace nào mà không cần label release — đây là cách
    các monitor Web API `ml-serving` được scrape.
  - Grafana admin từ `existingSecret: grafana-admin`; `persistence.enabled: false` (dashboard
    re-provision từ ConfigMap); sidecar watch các ConfigMap gắn label `grafana_dashboard` /
    `grafana_datasource` ở MỌI namespace.
  - `kubeControllerManager/Scheduler/Proxy/Etcd.enabled: false` — Kind không expose các endpoint này,
    nên scrape job của chúng chỉ tạo target down.

## Các bước triển khai

Đặt biến chung:
```bash
NS=observability
RELEASE=kps
CHART_VERSION=65.8.1
VALUES=deploy/observability/kube_prometheus_stack_values.yaml
```

**Bước 1 — Tạo namespace** (idempotent):
```bash
kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS"
```

**Bước 2 — Tạo Secret admin Grafana** (password ngẫu nhiên, chỉ tạo một lần; giá trị không vào
git):
```bash
kubectl -n "$NS" get secret grafana-admin >/dev/null 2>&1 || \
kubectl -n "$NS" create secret generic grafana-admin \
  --from-literal=admin-user=admin \
  --from-literal=admin-password="$(openssl rand -base64 18)"
```

**Bước 3 — Thêm helm repo:**
```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update prometheus-community
```

**Bước 4 — Cài kube-prometheus-stack** (ghim version, `--wait` chờ sẵn sàng):
```bash
helm upgrade --install "$RELEASE" prometheus-community/kube-prometheus-stack \
  --namespace "$NS" --version "$CHART_VERSION" \
  --values "$VALUES" --wait --timeout 10m
kubectl -n "$NS" rollout status deploy/kps-grafana --timeout=5m
kubectl -n "$NS" rollout status statefulset/prometheus-kps-prometheus --timeout=5m
```

**Bước 5 — Đăng ký scrape target Web API + import dashboard** (sidecar Grafana tự nạp ConfigMap):
```bash
kubectl apply -f deploy/observability/servicemonitor_web_apis.yaml
kubectl apply -f deploy/observability/grafana_dashboard_web_apis.yaml
```

Hai image Web API PHẢI được build với thay đổi observability (chúng expose `/metrics`). Nếu một
target DOWN, rebuild + `kubectl rollout restart` API đó (tag image không đổi nên chỉ Helm sẽ không
restart pod). Xem gotcha feast `/metrics` ở cuối tài liệu.

## Kiểm tra

```bash
kubectl -n observability get pods
# Mong đợi (đều Running):
#   kps-grafana-xxxx                         3/3
#   kps-kube-state-metrics-xxxx              1/1
#   kps-prometheus-node-exporter-xxxx        1/1  (mỗi node một)
#   prometheus-kps-prometheus-0              2/2
#   kps-operator-xxxx                        1/1

# Prometheus có các target Web API UP:
kubectl -n observability port-forward svc/kps-prometheus 9090:9090 &
#   mở http://localhost:9090/targets → serviceMonitor/ml-serving/{feature-retrieval,drift-detection}-api UP

# Đăng nhập Grafana (lấy password admin đã sinh — không bao giờ in vào git):
kubectl -n observability get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d; echo
kubectl -n observability port-forward svc/kps-grafana 3000:80 &
#   mở http://localhost:3000 → user "admin"
```

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/observability/servicemonitor_web_apis.yaml
helm uninstall kps -n observability
# CRD được giữ lại theo thiết kế; chỉ xóa nếu bạn chắc chắn:
#   kubectl delete crd $(kubectl get crd | grep monitoring.coreos.com | awk '{print $1}')
```

## Xử lý sự cố

- **Target Prometheus DOWN cho một Web API** → pod ra đời trước build observability (không có
  `/metrics`). Rebuild + redeploy image API (xem deploy guide của nó), rồi ServiceMonitor chuyển UP.
- **Pod Pending vì memory** → worker node Kind đã đầy. Stack này đã được làm gọn (Alertmanager tắt,
  request nhỏ). Giải phóng memory chỗ khác hoặc giảm `retention`/requests của Prometheus trong file
  values.
- **Grafana CrashLoop tham chiếu grafana-admin** → Secret bị xóa; chạy lại Bước 2 (tạo lại nó), rồi
  `kubectl rollout restart deploy/kps-grafana -n observability`.
- **Clock skew sau reboot dual-boot** → giờ node lệch làm hỏng TLS tới API server; xác minh `date`
  trên host và `kubectl -n kube-system get pods` trước khi debug sâu.
- **Web API `/metrics` trả HTTP 200 nhưng body rỗng** → Feast (import lazy ở lần gọi `/features`
  đầu) set `PROMETHEUS_MULTIPROC_DIR`, làm `expose()` của `prometheus_fastapi_instrumentator` chuyển
  sang chế độ multiprocess và phục vụ một registry rỗng. Đã sửa trong code: cả hai API phục vụ
  `/metrics` qua một route tự viết gọi `generate_latest(REGISTRY)` (single-process), độc lập với env
  var đó.

## Web API `/metrics` — gotcha multiprocess của feast

`prometheus_fastapi_instrumentator` thường phục vụ `/metrics` qua `.expose(app)`, tự phát hiện
`PROMETHEUS_MULTIPROC_DIR` và khi có, đọc file metric `.db` từ thư mục đó thay vì registry
in-process. Feast 0.64 set env var đó lúc import (`/tmp/feast_metrics_*`), nên trên feature-retrieval
API các HTTP counter (nằm trong default registry in-process) biến mất khỏi `/metrics` sau lần lookup
feature đầu tiên. Vì vậy cả hai service tự đăng ký `/metrics` và luôn trả
`generate_latest(prometheus_client.REGISTRY)` — xem `*/observability.py::instrument_metrics`.

---

[← Danh mục tài liệu](../README.md)
