# Observability

Một hệ thống phân tán chỉ vận hành được nếu nhìn thấy được. Stack observability của nền tảng nằm
trong namespace `observability` và gom **ba trụ cột tín hiệu** — metrics, logs, traces — cộng thêm
một pipeline giám sát model-drift. Grafana hiển thị metrics, logs và drift; trace xem trong Jaeger UI.

| Trụ cột | Component | Deploy guide |
|---------|-----------|--------------|
| Metrics | kube-prometheus-stack (Prometheus + Grafana + node-exporter + kube-state-metrics) | [`deploy/observability_metrics.md`](deploy/observability_metrics.md) |
| Logs | Loki + Promtail | [`deploy/observability_logs.md`](deploy/observability_logs.md) |
| Traces | Jaeger + OpenTelemetry | [`deploy/observability_tracing.md`](deploy/observability_tracing.md) |
| Drift | Airflow `data_drift_monitor` → Prometheus Pushgateway → Grafana | [`deploy/observability_drift.md`](deploy/observability_drift.md) |

## Metrics

Hai mối quan tâm, đều được Prometheus scrape và hiển thị trong Grafana:

- **Compute telemetry** (CPU / RAM / disk / network) — `node-exporter` (mỗi node) +
  `kube-state-metrics` + kubelet/cAdvisor. Vẽ bằng các dashboard sẵn có của kube-prometheus-stack
  ("Node Exporter / Nodes", "Kubernetes / Compute Resources").
- **Web API metrics** (req/s, request count, failures, latency) — Feature Retrieval và Drift
  Detection API expose metric Prometheus tại `/metrics` qua `prometheus-fastapi-instrumentator`,
  được scrape qua một `ServiceMonitor` mỗi cái.

Instrumentation được nối trong `observability.py::instrument_metrics` của mỗi service. Lưu ý route
`/metrics` được tự viết (không dùng `Instrumentator.expose()`) vì Feast set
`PROMETHEUS_MULTIPROC_DIR`, mà nếu không thì `expose()` sẽ phục vụ một registry multiprocess rỗng —
xem [Triển khai metrics](deploy/observability_metrics.md).

Dashboard compute telemetry của node:

![Grafana dashboard Node Exporter: CPU, memory, disk, network của node](./images/node_exporter.png)

Dashboard tùy biến "Fraud Web APIs — Request Metrics" (request rate theo endpoint, tổng request, tỉ
lệ lỗi 4xx/5xx, p95 latency):

![Grafana dashboard request metrics của hai Web API](./images/dashboard_metrics.png)

## Logs

**Loki** (single-binary, filesystem storage) + **Promtail** (DaemonSet) thu stdout của mọi pod trên
cả hai node và ship về Loki kèm các label Kubernetes (`namespace`, `app`, `pod`, `container`,
`node_name`). Loki được đăng ký làm Grafana datasource, nên log được khám phá trong chính Grafana:
Explore → **Loki** → ví dụ `{namespace="ml-serving", app="feature-retrieval-api"}`.

![Grafana Explore truy vấn log Loki của service trong namespace ml-serving](./images/loki_logs.png)

Deploy: [`deploy/observability_logs.md`](deploy/observability_logs.md) (loki-stack 2.10.3). Lưu ý:
chart tự ship một Loki datasource trùng (`isDefault: true`) va chạm với default Prometheus; bước cài
bóc label `grafana_datasource` của nó để chỉ datasource ta kiểm soát được nạp.

## Traces

**Jaeger all-in-one** (OTLP receiver trên 4317/4318, in-memory storage) thu thập distributed trace.
Cả hai Web API auto-instrument FastAPI qua OpenTelemetry (`observability.py::instrument_tracing`) và
export span qua OTLP/gRPC tới `jaeger-collector.observability:4317`, điều khiển bởi Helm value
`tracing.otlpEndpoint`. Span hiện được tạo ở tầng FastAPI; lời gọi tới KServe và
Redis chưa được instrument. Trace xem trong Jaeger UI:

![Jaeger UI: danh sách trace và chi tiết một trace của feature-retrieval-api](./images/jaeger.png)

Deploy: `deploy/observability/jaeger.yaml`; xem [`deploy/observability_tracing.md`](deploy/observability_tracing.md).

## Giám sát model-drift

DAG Airflow **`data_drift_monitor`** (`@hourly`) chạy hai stage `KubernetesPodOperator` trên image
`fraud/drift-monitor`:

1. **score_drift** — kéo snapshot mới nhất của `gold.feat_customer_total_orders_90d` từ offline
   store, score từng feature so với reference lúc train bằng **PSI** (không có ground truth cho drift
   online), và đẩy `fraud_feature_drift_psi{feature}`, `…_max_psi`, `…_alert`, `…_observations` lên
   Prometheus **Pushgateway** (scrape qua một ServiceMonitor).
2. **trigger_retrain** — gọi **Kubeflow Pipelines** API để khởi động một run của pipeline `Training*`
   mới nhất dưới experiment `drift-retrain`. Bước này chạy sau mỗi lần score, chưa phụ thuộc ngưỡng PSI.

DAG chạy với hai task đều success:

![Airflow DAG data_drift_monitor: score_drift → trigger_retrain đều xanh](./images/dag_drift_monitor.png)

Grafana vẽ PSI đẩy từ Pushgateway trong dashboard "Feature Drift — PSI Monitor":

![Grafana dashboard PSI drift: Max PSI + PSI per feature](./images/drift_monitor.png)

Và run retrain được task `trigger_retrain` tạo trong Kubeflow:

![Kubeflow Pipelines: run drift-retrain do task trigger_retrain tạo](./images/retrain.png)

Code: `pipelines/drift_monitor/` (PSI + push + KFP trigger) và `pipelines/dags/data_drift_monitor.py`.
Deploy: [`deploy/observability_drift.md`](deploy/observability_drift.md).

## Truy cập nhanh

```bash
kubectl -n observability port-forward svc/kps-grafana 3000:80 &        # Grafana (user admin)
kubectl -n observability get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d; echo
kubectl -n observability port-forward svc/kps-prometheus 9090:9090 &   # Prometheus
kubectl -n observability port-forward svc/jaeger-query 16686:16686 &   # Jaeger UI
```

Mẹo: chạy load test (`services/feature_retrieval_api/loadtest` hoặc `deploy/keda/loadtest.sh`)
khoảng một phút trước khi xem metrics/logs/traces để panel có dữ liệu live.

---

[← Danh mục tài liệu](README.md)
