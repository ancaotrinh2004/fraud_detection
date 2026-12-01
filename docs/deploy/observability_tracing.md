# Triển khai Observability: Traces (Jaeger + OpenTelemetry)

Triển khai distributed tracing từ đầu.

## Mục đích

Deploy **Jaeger all-in-one** vào namespace `observability` và đấu nối hai Web API để export span
**OpenTelemetry** tới nó qua OTLP/gRPC. Cung cấp trụ cột **Traces** của observability. Mỗi API auto-instrument
FastAPI (span của route + HTTP outbound), nên một lời gọi `/predict` trên Feature Retrieval API tạo
ra một trace gồm cả lời gọi tới inference engine KServe.

## Điều kiện tiên quyết

- Cluster Kind đang chạy; namespace `observability`.
- Hai image Web API đã build với thay đổi observability (chúng gói OpenTelemetry SDK; tracing chỉ
  bật khi `OTEL_EXPORTER_OTLP_ENDPOINT` được set).
- Công cụ: `kubectl`, `helm` v3.

## Cấu hình

- Jaeger: `deploy/observability/jaeger.yaml` — `jaegertracing/all-in-one:1.60`,
  `COLLECTOR_OTLP_ENABLED=true` (OTLP gRPC 4317 + HTTP 4318), in-memory storage
  (`MEMORY_MAX_TRACES=20000`), requests `cpu 50m / mem 128Mi`, limit `mem 384Mi`. Hai Service:
  `jaeger-collector` (4317/4318, endpoint ingest) và `jaeger-query` (16686, UI).
- Đấu nối API: Helm value `tracing.otlpEndpoint` (giờ default
  `jaeger-collector.observability.svc.cluster.local:4317`) được render vào env var
  `OTEL_EXPORTER_OTLP_ENDPOINT`. Instrumentation nằm trong `observability.py::instrument_tracing`
  của mỗi service (OTLP gRPC exporter, `insecure=True`, resource `service.name`).

## Các bước triển khai

**Bước 1 — Deploy Jaeger:**
```bash
kubectl apply -f deploy/observability/jaeger.yaml
kubectl -n observability rollout status deploy/jaeger
```

**Bước 2 — Trỏ các API tới collector** (default đã bake sẵn trong values.yaml; chỉ cần upgrade
tường minh nếu trước đó nó bị tắt):
```bash
helm upgrade feature-retrieval-api deploy/feature_retrieval_api/helm -n ml-serving \
  --reuse-values --set image.tag=0.1.0 \
  --set tracing.otlpEndpoint=jaeger-collector.observability.svc.cluster.local:4317 --wait
helm upgrade drift-detection-api deploy/drift_detection_api/helm -n ml-serving \
  --reuse-values --set image.tag=0.1.0 \
  --set tracing.otlpEndpoint=jaeger-collector.observability.svc.cluster.local:4317 --wait
```

## Kiểm tra

```bash
kubectl -n observability get pods -l app=jaeger      # jaeger-xxxx 1/1 Running

# Xác nhận cả hai service đã đăng ký trace (sau chút traffic):
JPOD=$(kubectl -n observability get pod -l app=jaeger -o jsonpath='{.items[0].metadata.name}')
kubectl -n observability exec "$JPOD" -- wget -qO- 'http://localhost:16686/api/services'
# Mong đợi: {"data":["feature-retrieval-api","drift-detection-api"], ...}

# Duyệt trace trong UI:
kubectl -n observability port-forward svc/jaeger-query 16686:16686 &
#   mở http://localhost:16686 → Service = feature-retrieval-api → Find Traces
```

## Gỡ cài đặt và rollback

```bash
# Tắt tracing trên các API (endpoint rỗng → instrumentation là no-op):
helm upgrade feature-retrieval-api deploy/feature_retrieval_api/helm -n ml-serving \
  --reuse-values --set tracing.otlpEndpoint="" --wait
helm upgrade drift-detection-api  deploy/drift_detection_api/helm  -n ml-serving \
  --reuse-values --set tracing.otlpEndpoint="" --wait
kubectl delete -f deploy/observability/jaeger.yaml
```

## Xử lý sự cố

- **Không có service trong Jaeger** → pod API thiếu `OTEL_EXPORTER_OTLP_ENDPOINT` (kiểm tra
  `kubectl -n ml-serving get deploy <api> -o jsonpath='{...env...}'`), hoặc chưa có traffic (span
  export theo batch — gửi vài request và chờ ~10s).
- **Connection refused khi export span** → endpoint phải là host:port KHÔNG có scheme (gRPC +
  `insecure=True`); `jaeger-collector.observability.svc.cluster.local:4317`.
- **Trace biến mất sau khi restart** → in-memory storage là cố ý trên Kind; dùng backend bền vững
  (Badger/Elasticsearch) nếu cần durability.

---

[← Danh mục tài liệu](../README.md)
