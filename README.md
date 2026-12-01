# Fraud Detection Platform

Nền tảng **phát hiện gian lận giao dịch** end-to-end trên Kubernetes: từ sinh dữ liệu, xử lý
batch + streaming, feature store, huấn luyện model, tới serving online, giám sát drift và
observability. Toàn bộ chạy trên một cluster **Kind** cục bộ.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Kind-326CE5?logo=kubernetes&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Flink](https://img.shields.io/badge/Flink-1.20-E6526F?logo=apacheflink&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-3.14-0194E2?logo=mlflow&logoColor=white)

| PR-AUC | `/predict` p50 | `/predict` p95 | `/predict` p99 |
|:---:|:---:|:---:|:---:|
| **0.8178** | **510 ms** | **1800 ms** | **2100 ms** |

Điều kiện đo: [Kết quả](#kết-quả).

## Mục lục

- [Bài toán](#bài-toán)
- [Kiến trúc](#kiến-trúc)
- [Công nghệ](#công-nghệ)
- [Kết quả](#kết-quả)
- [Bắt đầu nhanh](#bắt-đầu-nhanh)
- [Triển khai lên Kind](#triển-khai-lên-kind)
- [Sử dụng API](#sử-dụng-api)
- [Kiểm thử](#kiểm-thử)
- [Cấu trúc repository](#cấu-trúc-repository)
- [Tài liệu](#tài-liệu)
- [Giới hạn](#giới-hạn)

## Bài toán

Gian lận thanh toán là bài toán **mất cân bằng lớp** và **đối kháng**: giao dịch gian lận chiếm tỷ
lệ nhỏ, còn hành vi của kẻ gian thay đổi liên tục. Ba yêu cầu kỹ thuật chính:

1. **Feature nhất quán** giữa lúc train (offline) và lúc dự đoán (online).
2. **Dự đoán online** chỉ từ `customer_id`, không bắt client tự tính feature.
3. **Phát hiện drift** khi dữ liệu lệch khỏi phân phối lúc train, và train lại.

## Kiến trúc

![Kiến trúc tổng thể: batch, streaming, feature store, training, serving và observability](docs/images/Architecture.png)

| Luồng | Các bước |
|---|---|
| **Batch** | Raw (Parquet/MinIO) → Bronze → Silver (Delta) → Gold (PostgreSQL) → feature 90 ngày. Spark xử lý, Airflow điều phối DP1–DP3 |
| **Streaming** | Kafka `transactions_stream` → Flink (dedup, tumbling window) → Kafka `transaction_features` → Redis và PostgreSQL |
| **Feature store** | Feast: offline trên PostgreSQL, online trên Redis, materialize mỗi giờ |
| **Training** | Kubeflow: load → split → train (XGBoost + Dask) → đăng ký MLflow; version dữ liệu bằng Delta |
| **Serving** | NGINX → Feature Retrieval API → Redis lấy feature → KServe → xác suất gian lận |
| **Drift** | Airflow tính PSI mỗi giờ → Pushgateway → Grafana, rồi gọi pipeline training |

## Công nghệ

| Lớp | Công nghệ |
|---|---|
| Xử lý dữ liệu | Spark 3.5, Flink 1.20, Kafka (Strimzi) |
| Lưu trữ | MinIO + Delta Lake, PostgreSQL 16, Redis |
| Điều phối | Airflow 2.9, Kubeflow Pipelines |
| Chất lượng, governance | Great Expectations, DataHub |
| ML | Feast, XGBoost, Dask, MLflow |
| Serving | FastAPI, KServe (RawDeployment), KEDA, NGINX Ingress |
| Observability | Prometheus, Grafana, Loki + Promtail, OpenTelemetry + Jaeger |
| Công cụ | uv, ruff, pytest, hypothesis, mutmut, Locust |

## Kết quả

### Chất lượng model

| Metric | Giá trị |
|---|---:|
| **PR-AUC** | **0.8178** |

PR-AUC là metric chính vì dữ liệu mất cân bằng lớp: accuracy dễ gây hiểu nhầm khi đa số giao dịch
là hợp lệ. Label dùng để train và đánh giá là **dữ liệu tổng hợp**.

### Latency

Locust, 60 giây, đo ngày 2026-07-11 trên máy cục bộ. Kịch bản tham chiếu: 50 user đồng thời, một
replica.

| Endpoint | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|
| **`POST /predict`** | **510** | **1800** | **2100** |
| `GET /features/{id}` | 160 | 590 | 750 |

`/predict` gồm lấy feature từ Feast/Redis **và** gọi KServe. Đây là latency **dưới tải đồng thời**,
không phải latency của một request đơn lẻ (nhanh nhất 11 ms). Kết quả chưa đạt mức vài chục ms mà
authorize thanh toán thường cần.

Nguồn: [báo cáo Locust](services/feature_retrieval_api/loadtest/feature_api_load_report.html).

## Bắt đầu nhanh

Phần này chạy cục bộ, **không cần cluster**. Yêu cầu: Python 3.11 và [uv](https://docs.astral.sh/uv/).

```bash
# Cài môi trường từ uv.lock
uv sync

# Sinh dữ liệu mẫu vào generated_data/
uv run python -m data_generator all --config data_generator/configs/sample.yaml

# Chạy test của project gốc
uv run pytest tests
```

Đổi `--config` để dùng cấu hình khác trong [`data_generator/configs/`](data_generator/configs/).

## Triển khai lên Kind

Yêu cầu: Docker, `kind` 0.20, `kubectl`, `helm` 4. Bước tạo cluster cần khoảng 4 GB RAM và 15 GB
disk; chạy toàn bộ nền tảng cần nhiều hơn đáng kể, nên bật từng nhóm theo nhu cầu.

```bash
cp .env.example .env        # điền giá trị, không commit file này
kind create cluster --config deploy/kind/cluster.yaml
kubectl config use-context kind-fraud-detection
```

Sau đó làm theo từng guide:

| # | Nhóm | Guide |
|---|---|---|
| 1 | Cluster, lưu trữ | [Kind](docs/deploy/kind.md) → [MinIO](docs/deploy/minio.md) → [PostgreSQL](docs/deploy/postgres.md) → [Redis](docs/deploy/redis.md) |
| 2 | Batch | [Spark](docs/deploy/spark_jobs.md) → [Airflow](docs/deploy/airflow.md) |
| 3 | Streaming | [Kafka](docs/deploy/kafka_strimzi.md) → [Flink](docs/deploy/flink.md) → [Feast stream](docs/deploy/feast_stream.md) |
| 4 | Training | [MLflow](docs/deploy/mlflow.md) → [Kubeflow](docs/deploy/kubeflow.md) |
| 5 | Serving | [cert-manager](docs/deploy/cert_manager.md) → [KServe](docs/deploy/kserve.md) → [Predictor](docs/deploy/inference_predictor.md) → [Feature API](docs/deploy/feature_retrieval_api.md) → [Drift API](docs/deploy/drift_detection_api.md) |
| 6 | Vận hành | [Metrics](docs/deploy/observability_metrics.md) → [Logs](docs/deploy/observability_logs.md) → [Traces](docs/deploy/observability_tracing.md) → [Drift](docs/deploy/observability_drift.md) → [KEDA](docs/deploy/keda.md) → [NGINX](docs/deploy/nginx_ingress.md) |
| 7 | Governance (tùy chọn) | [DataHub](docs/deploy/datahub.md) |

Truy cập giao diện qua port-forward (chạy từng lệnh ở terminal riêng):

| Giao diện | Lệnh | Địa chỉ |
|---|---|---|
| Airflow | `kubectl port-forward -n airflow svc/airflow-webserver 8080:8080` | `localhost:8080` |
| Kubeflow | `kubectl port-forward -n kubeflow svc/ml-pipeline-ui 8095:80` | `localhost:8095` |
| MLflow | `kubectl port-forward -n ml-serving svc/mlflow 5000:5000` | `localhost:5000` |
| Grafana | `kubectl port-forward -n observability svc/kps-grafana 3000:80` | `localhost:3000` |
| Jaeger | `kubectl port-forward -n observability svc/jaeger-query 16686:16686` | `localhost:16686` |

## Sử dụng API

```bash
kubectl port-forward -n ml-serving svc/feature-retrieval-api 8000:80

curl -s -X POST localhost:8000/predict \
  -H 'content-type: application/json' \
  -d '{"customer_id": "CUST_82268"}'
```

| Trường trong response | Ý nghĩa |
|---|---|
| `features`, `found` | Feature online, và có tìm thấy khách hàng hay không |
| `prediction` | Xác suất gian lận |
| `is_fraud` | `prediction >= 0.5` |
| `inference_available` | `false` khi KServe không truy cập được; API vẫn trả feature |

Đầy đủ endpoint: [Feature Retrieval API](docs/feature_retrieval_api.md),
[Drift Detection API](docs/drift_detection_api.md).

## Kiểm thử

Mỗi service là một uv project độc lập, nên chạy test riêng:

```bash
uv run pytest tests                                          # 36 test
uv run --directory services/drift_detection_api pytest       # 34 test
uv run --directory services/feature_retrieval_api pytest     # 23 test
uv run --directory services/inference_predictor pytest       # 7 test
```

Chạy lại load test (cần Feature API đang port-forward ở cổng 8000):

```bash
cd services/feature_retrieval_api
uv run locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s \
  --host http://localhost:8000 --html loadtest/feature_api_load_report.html
```

## Cấu trúc repository

```text
.
├── data_generator/     # sinh dữ liệu batch + streaming, tiêm lỗi chất lượng
├── processing/         # Spark jobs (batch) và Flink jobs (streaming)
├── pipelines/          # Airflow DAGs và drift monitor
├── data_quality/       # Great Expectations
├── governance/         # đẩy metadata, lineage, contract lên DataHub
├── feature_store/      # định nghĩa Feast, stream ingest
├── ml/                 # notebook, label generator, Kubeflow pipeline
├── services/           # Feature API, Drift API, KServe predictor
├── deploy/             # Helm values và manifest theo component
├── docs/               # tài liệu, deploy guide, hình ảnh
└── tests/              # test của project gốc
```

## Tài liệu

Danh mục đầy đủ: [`docs/`](docs/README.md) · [Kiến trúc](docs/architecture.md)

| Data Engineering | ML & Serving | Vận hành & thiết kế |
|---|---|---|
| [Data Generator](docs/data_generator.md) | [Feature Store](docs/feature_store.md) | [Observability](docs/observability.md) |
| [Schema Design](docs/schema_design.md) | [Training Notebook](docs/ml_notebook.md) | [Autoscaling](docs/autoscaling.md) |
| [Spark Optimization](docs/spark_optimization.md) | [Training Pipeline](docs/ml_training_pipeline.md) | [Gateway](docs/gateway.md) |
| [Flink Streaming](docs/flink_streaming.md) | [Inference Serving](docs/inference_serving.md) | [Testing](docs/testing.md) |
| [Data Quality](docs/data_quality.md) | [Feature Retrieval API](docs/feature_retrieval_api.md) | [Design Patterns](docs/design_patterns.md) |
| [DataHub Governance](docs/datahub_governance.md) | [Drift Detection API](docs/drift_detection_api.md) | [Low-level ML Design](docs/ml_low_level_design.md) |

## Giới hạn

Giới hạn hiện tại:

- **Feature streaming chưa vào model.** Model chỉ dùng hai feature batch 90 ngày.
- **Batch và streaming dùng hai bộ dữ liệu độc lập.** Event Kafka thô chưa được lưu vào lakehouse.
- **Retrain chạy theo lịch mỗi giờ**, chưa phụ thuộc kết quả drift, và có thể trúng cache của Kubeflow.
- **Model mới chưa tự lên serving**; cần đổi version/alias và restart predictor.
- **Trace chưa xuyên suốt** tới KServe và Redis; chưa có alert.

