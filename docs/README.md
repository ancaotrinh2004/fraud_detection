# Tài liệu Fraud Detection Platform

Mới tiếp cận dự án? Đọc [Kiến trúc](architecture.md), rồi [triển khai cluster Kind](deploy/kind.md).

## Tổng quan

| Tài liệu | Nội dung |
|---|---|
| [Kiến trúc](architecture.md) | Các luồng dữ liệu, thành phần và giới hạn |
| [Design Patterns](design_patterns.md) | Tổ chức repository và pattern trong code |
| [Testing](testing.md) | Unit, property-based, mutation, load test |

## Data Engineering

| Tài liệu | Nội dung |
|---|---|
| [Data Generator](data_generator.md) | Sinh dữ liệu và tiêm lỗi chất lượng |
| [Schema Design](schema_design.md) | Medallion, star schema, SCD2, index |
| [Spark Optimization](spark_optimization.md) | Baseline và bản tối ưu của luồng batch |
| [Flink Streaming](flink_streaming.md) | Window, watermark, dedup, late event |
| [Data Quality](data_quality.md) | Great Expectations |
| [DataHub Governance](datahub_governance.md) | Lineage, assertion, data contract |

## Machine Learning

| Tài liệu | Nội dung |
|---|---|
| [Feature Store](feature_store.md) | Feast offline/online, stream ingest |
| [Training Notebook](ml_notebook.md) | Thí nghiệm XGBoost |
| [Training Pipeline](ml_training_pipeline.md) | Kubeflow, Dask, MLflow, data versioning |
| [Inference Serving](inference_serving.md) | KServe predictor |
| [Low-level ML Design](ml_low_level_design.md) | Các class của đường serving |

## API và vận hành

| Tài liệu | Nội dung |
|---|---|
| [Feature Retrieval API](feature_retrieval_api.md) | Lấy feature và dự đoán |
| [Drift Detection API](drift_detection_api.md) | Chấm PSI theo batch |
| [Observability](observability.md) | Metrics, logs, traces, drift |
| [Autoscaling](autoscaling.md) | KEDA theo request rate |
| [Gateway](gateway.md) | NGINX Ingress |

## Hướng dẫn triển khai

| Nhóm | Guide |
|---|---|
| Nền tảng | [Kind](deploy/kind.md) · [MinIO](deploy/minio.md) · [PostgreSQL](deploy/postgres.md) · [Redis](deploy/redis.md) |
| Batch | [Spark](deploy/spark_jobs.md) · [Airflow](deploy/airflow.md) |
| Streaming | [Kafka](deploy/kafka_strimzi.md) · [Kafka UI](deploy/kafka_ui.md) · [Flink](deploy/flink.md) · [Feast stream](deploy/feast_stream.md) |
| ML | [MLflow](deploy/mlflow.md) · [Kubeflow](deploy/kubeflow.md) |
| Serving | [cert-manager](deploy/cert_manager.md) · [KServe](deploy/kserve.md) · [Predictor](deploy/inference_predictor.md) · [Predictor (xgboost runtime)](deploy/inference_kserve.md) · [Feature API](deploy/feature_retrieval_api.md) · [Drift API](deploy/drift_detection_api.md) |
| Vận hành | [Metrics](deploy/observability_metrics.md) · [Logs](deploy/observability_logs.md) · [Traces](deploy/observability_tracing.md) · [Drift](deploy/observability_drift.md) · [KEDA](deploy/keda.md) · [NGINX](deploy/nginx_ingress.md) |
| Governance | [DataHub](deploy/datahub.md) |

Viết guide mới theo [mẫu có sẵn](templates/deploy_guide_template.md).
