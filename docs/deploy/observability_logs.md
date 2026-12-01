# Triển khai Observability: Logs (Loki + Promtail)

Triển khai nửa logs của observability stack từ đầu.

## Mục đích

Deploy **grafana/loki-stack** (Loki single-binary + Promtail DaemonSet) vào namespace
`observability`. Cung cấp trụ cột **Logs** của observability. Promtail tail stdout của mọi pod trên mỗi node
và ship dòng log tới Loki kèm label Kubernetes (`namespace`, `pod`, `container`, `app`); Loki được
thêm làm Grafana datasource nên log query được trong cùng Grafana với metrics (Explore → Loki, ví dụ
`{namespace="ml-serving"}`).

## Điều kiện tiên quyết

- Cluster Kind đang chạy: `kind get clusters` → `fraud-detection`.
- Namespace `observability` với metrics stack đã cài ([`observability_metrics.md`](observability_metrics.md)) — tái
  dùng Grafana đó.
- Công cụ: `kubectl`, `helm` v3.
- Không cần secret (filesystem storage trên Kind).

## Cấu hình

- Chart: `grafana/loki-stack`, version **2.10.3** (Loki v2.9.3 + Promtail).
- Values: `deploy/observability/loki_stack_values.yaml`. Các lựa chọn chính:
  - `loki` single-binary, `persistence` 3Gi (Kind `local-path`), retention 72h, requests
    `cpu 100m / mem 192Mi`, limit `mem 512Mi`.
  - `promtail` DaemonSet, requests `cpu 50m / mem 96Mi`, limit `mem 192Mi`.
  - `grafana.enabled: false`, `prometheus.enabled: false` — tái dùng kube-prometheus-stack.
- Datasource: `deploy/observability/grafana_datasource_loki.yaml` — một ConfigMap gắn label
  `grafana_datasource: "1"` trỏ Grafana tới `http://loki.observability.svc:3100`; sidecar Grafana tự
  import (không cần restart).

## Các bước triển khai

Đặt biến chung:
```bash
NS=observability
CHART_VERSION=2.10.3
```

**Bước 1 — Tạo namespace** (nếu chưa có) và thêm helm repo:
```bash
kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS"
helm repo add grafana https://grafana.github.io/helm-charts
helm repo update grafana
```

**Bước 2 — Cài loki-stack** (ghim version, `--wait`):
```bash
helm upgrade --install loki grafana/loki-stack \
  --namespace "$NS" --version "$CHART_VERSION" \
  --values deploy/observability/loki_stack_values.yaml --wait --timeout 10m
```

**Bước 3 — Đăng ký Loki làm Grafana datasource.** GOTCHA: chart loki-stack ship ConfigMap datasource
CỦA NÓ (tên "Loki", `isDefault:true`) cũng gắn label `grafana_datasource`, va chạm với datasource ta
kiểm soát VÀ với default Prometheus của kube-prometheus-stack → Grafana provisioning lỗi (HTTP 500
khi reload). Bóc label khỏi CM của chart để sidecar bỏ qua nó, rồi apply cái của ta
(`isDefault:false`, URL Loki FQDN):
```bash
kubectl -n "$NS" label configmap loki-loki-stack grafana_datasource- 2>/dev/null || true
kubectl apply -f deploy/observability/grafana_datasource_loki.yaml
```

**Bước 4 — Chờ Loki + Promtail sẵn sàng:**
```bash
kubectl -n "$NS" rollout status statefulset/loki --timeout=5m
kubectl -n "$NS" rollout status daemonset/loki-promtail --timeout=5m
```

## Kiểm tra

```bash
kubectl -n observability get pods -l 'app in (loki,promtail)'
# Mong đợi (Running):
#   loki-0                 1/1
#   loki-promtail-xxxxx    1/1   (mỗi node một)

# Query log trực tiếp từ Loki (5 phút gần nhất của một Web API):
kubectl -n observability exec loki-0 -- \
  wget -qO- 'http://localhost:3100/loki/api/v1/query_range?query={namespace="ml-serving"}&limit=5'

# Hoặc trong Grafana: Explore → datasource "Loki" → {namespace="ml-serving", app="feature-retrieval-api"}
kubectl -n observability port-forward svc/kps-grafana 3000:80 &
```

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/observability/grafana_datasource_loki.yaml
helm uninstall loki -n observability
```

## Xử lý sự cố

- **Promtail CrashLoop / không có log** → trên Kind, Promtail đọc `/var/log/pods`; đảm bảo
  DaemonSet mount host path (mặc định trong chart). Kiểm tra
  `kubectl -n observability logs ds/loki-promtail`.
- **Grafana không có Loki datasource** → ConfigMap datasource phải mang label
  `grafana_datasource: "1"` và nằm ở namespace sidecar watch (searchNamespace ALL). Apply lại, rồi
  `kubectl -n observability logs deploy/kps-grafana -c grafana-sc-datasources`.
- **Loki OOM / đầy disk trên Kind** → giảm retention (`retention_period`) hoặc kích thước PVC trong
  file values.

---

[← Danh mục tài liệu](../README.md)
