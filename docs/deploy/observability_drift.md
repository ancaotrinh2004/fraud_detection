# Triển khai Observability: Giám sát Data-Drift (PushGateway + DAG + retrain)

Triển khai pipeline giám sát drift từ đầu.

## Mục đích

Vòng khép kín của observability:

- (1) Một Airflow pipeline (`data_drift_monitor`) định kỳ kéo từ OFFLINE feature store, so phân
  phối live vs reference lúc train (PSI — không có ground truth cho drift online), và đẩy các gauge
  drift lên Prometheus **Pushgateway** để Grafana hiển thị.
- (1) Bước cuối của pipeline gọi **Kubeflow Pipelines API** để trigger một lần retrain.

Component: một Deployment `prom/pushgateway` (`observability`), một image `fraud/drift-monitor`
(`pipelines/drift_monitor/`) chạy như hai task `KubernetesPodOperator`, và một Grafana drift
dashboard.

## Điều kiện tiên quyết

- Cluster Kind; các namespace `observability`, `data-platform`, `kubeflow`, `airflow`.
- Metrics stack đã deploy ([`observability_metrics.md`](observability_metrics.md)) — cung cấp Prometheus + Grafana
  + cơ chế discovery ServiceMonitor dùng để scrape Pushgateway.
- Airflow đã deploy ([`airflow.md`](airflow.md)) với RBAC pod-create trong `data-platform`.
- Kubeflow Pipelines truy cập được tại `ml-pipeline.kubeflow:8888` với một training pipeline đã
  upload (tên prefix `Training`).
- Secret `postgres-credentials` trong `data-platform` (user/password/db của Postgres).

## Cấu hình

- **Pushgateway**: `deploy/observability/pushgateway.yaml` — `prom/pushgateway:v1.9.0`, Service
  `pushgateway:9091`, và một `ServiceMonitor` với `honorLabels: true` để Prometheus giữ nguyên các
  label feature được push.
- **Image drift-monitor**: `pipelines/drift_monitor/` (uv project → `requirements.txt`), Dockerfile
  multi-stage, image `fraud/drift-monitor:0.1.0` (~235 MB). Hai entrypoint:
  - `drift_monitor.py` — đọc snapshot mới nhất của `gold.feat_customer_total_orders_90d`, tính PSI
    vs `reference_profile.json`, push `fraud_feature_drift_psi{feature}`,
    `fraud_feature_drift_max_psi`, `fraud_feature_drift_alert`, `fraud_feature_drift_observations`
    lên Pushgateway (job `data_drift_monitor`).
  - `trigger_retrain.py` — KFP v1beta1 REST: chọn pipeline `Training*` mới nhất, đảm bảo experiment
    `drift-retrain`, tạo một run.
- **DAG**: `pipelines/dags/data_drift_monitor.py` — `score_drift >> trigger_retrain`, cả hai
  `KubernetesPodOperator` trong `data-platform`, `@hourly`. Bake vào image `fraud/airflow` (như các
  DAG khác).
- **Grafana dashboard**: `deploy/observability/grafana_dashboard_drift.yaml` (ConfigMap gắn label
  `grafana_dashboard`).

## Các bước triển khai

**Bước 1 — Pushgateway + ServiceMonitor của nó:**
```bash
kubectl apply -f deploy/observability/pushgateway.yaml
kubectl -n observability rollout status deploy/pushgateway
```

**Bước 2 — Build + load image drift-monitor.** Xuất `requirements.txt` từ uv (`--color never` để
tránh ANSI làm hỏng pip trong Docker), build multi-stage, rồi load vào Kind:
```bash
( cd pipelines/drift_monitor
  uv export --no-dev --no-emit-project --no-hashes --color never --format requirements-txt > requirements.txt )
DOCKER_BUILDKIT=1 docker build -t fraud/drift-monitor:0.1.0 pipelines/drift_monitor
kind load docker-image fraud/drift-monitor:0.1.0 --name fraud-detection
```

**Bước 3 — Rebuild image Airflow** để nó mang DAG mới, rồi restart scheduler + webserver:
```bash
DOCKER_BUILDKIT=1 docker build -t fraud/airflow:0.2.0 -f deploy/airflow/Dockerfile .
kind load docker-image fraud/airflow:0.2.0 --name fraud-detection
kubectl -n airflow rollout restart statefulset/airflow-scheduler deploy/airflow-webserver
```

**Bước 4 — Grafana drift dashboard:**
```bash
kubectl apply -f deploy/observability/grafana_dashboard_drift.yaml
```

**Bước 5 — Bật + chạy DAG:**
```bash
kubectl -n airflow exec airflow-scheduler-0 -c scheduler -- airflow dags unpause data_drift_monitor
kubectl -n airflow exec airflow-scheduler-0 -c scheduler -- airflow dags trigger data_drift_monitor
```

## Kiểm tra

```bash
# DAG load không có import error:
kubectl -n airflow exec airflow-scheduler-0 -c scheduler -- airflow dags list-import-errors   # No data found

# Cả hai task thành công:
kubectl -n airflow exec airflow-scheduler-0 -c scheduler -- \
  airflow tasks states-for-dag-run data_drift_monitor <run_id>
# Mong đợi: score_drift=success, trigger_retrain=success

# Metric drift đã tới Prometheus (qua Pushgateway):
kubectl -n observability exec prometheus-kps-prometheus-0 -c prometheus -- \
  wget -qO- 'http://localhost:9090/api/v1/query?query=fraud_feature_drift_max_psi'

# Một run retrain đã được tạo trong Kubeflow:
kubectl -n kubeflow exec deploy/ml-pipeline -- \
  wget -qO- 'http://localhost:8888/apis/v1beta1/runs?page_size=5'   # một run "drift-retrain-*"
```

## Gỡ cài đặt và rollback

```bash
kubectl -n airflow exec airflow-scheduler-0 -c scheduler -- airflow dags pause data_drift_monitor
kubectl delete -f deploy/observability/grafana_dashboard_drift.yaml
kubectl delete -f deploy/observability/pushgateway.yaml
# DAG biến mất khi bạn rebuild image Airflow không kèm file đó.
```

## Xử lý sự cố

- **PSI bằng 0 / status stable** → bình thường: generator chưa tiêm drift. Pipeline vẫn
  chứng minh cơ chế; drift hiện ra khi generator bật `offline.drift`.
- **`trigger_retrain` fail: không có pipeline prefix 'Training'** → upload training pipeline lên
  Kubeflow trước, hoặc đặt env DAG `TRAINING_PIPELINE_PREFIX`.
- **Task KPO kẹt `queued`** → Airflow thiếu RBAC pod-create trong `data-platform`; xem
  `deploy/airflow/rbac.yaml`.
- **Metric Pushgateway thiếu trong Prometheus** → kiểm tra ServiceMonitor `pushgateway` và việc
  Prometheus discover ServiceMonitor ở mọi namespace (xem [Triển khai metrics](observability_metrics.md)).

---

[← Danh mục tài liệu](../README.md)
