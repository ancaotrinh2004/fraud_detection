# Feature Retrieval API

Một service **FastAPI async** đóng vai đường vào của scoring thời gian thực: cho một customer id,
nó kéo feature của khách đó từ Feast **online** store (Redis) và chuyển tiếp tới inference engine
(KServe), trả về một dự đoán gian lận. Đây là service duy nhất mà một hệ thống bên ngoài (cổng
thanh toán) thực sự gọi trực tiếp. Deploy guide: [`deploy/feature_retrieval_api.md`](deploy/feature_retrieval_api.md).

Code: `services/feature_retrieval_api/` (uv project độc lập — Feast ghim numpy2/pyarrow, cùng lý do
như `feature_store/`).

## Endpoints

| Method | Path | Mục đích |
|--------|------|----------|
| GET | `/healthz` | Liveness — luôn 200 nếu process còn sống (không chạm dependency). |
| GET | `/readyz` | Readiness — 200 khi Feast registry/online store truy cập được, ngược lại 503. |
| GET | `/features/{customer_id}` | Feature online cho một customer (`found=false` nếu chưa materialize). |
| POST | `/predict` | Lấy feature **và** chuyển tiếp tới inference engine → xác suất gian lận. |

Body `POST /predict`: `{"customer_id": "CUST_82268"}`. Response mang `features`, `found`,
`prediction` (xác suất), `is_fraud` (`prediction >= 0.5`) và `inference_available`. Nếu inference
engine không được cấu hình/không truy cập được thì **degrade nhẹ nhàng** — feature vẫn được trả với
`inference_available=false` — nên API hữu dụng ngay cả trước khi KServe tồn tại.

## Thiết kế async

Mọi route handler đều `async`. SDK của Feast là đồng bộ và mở connection Postgres/Redis, nên mọi
lời gọi Feast chạy trong một worker thread qua `asyncio.to_thread` (`feast_client.py`), giữ event
loop rảnh. Lời gọi inference dùng `httpx.AsyncClient` (`inference.py`). Feast kết nối **lazy** ở lần
dùng đầu, nên pod khởi động và phục vụ `/healthz` được ngay cả khi online store tạm thời không sẵn
sàng.

## Tích hợp Feast

`FeatureService` bọc `FeatureStore(repo_path).get_online_features(...)` cho feature view
`customer_total_orders_90d` (feature `total_orders_90d`, `total_amount_90d`), key theo
`customer_id`. Chỉ `feature_repo/feature_store.yaml` được bake vào image — online read resolve
feature view từ **SQL registry** (Postgres DB `feast`), nên `definitions.py` (chỉ cần cho
`feast apply`) không được ship. Credential đến từ env (k8s Secret), không bao giờ inline.

## Validation pydantic & healthcheck

Model request/response trong `models.py`. `customer_id` là chuỗi bị ràng buộc độ dài (rỗng hoặc quá
dài → HTTP 422). Probe k8s chạm `/healthz` (liveness) và `/readyz` (readiness) — xem chart trong
`deploy/feature_retrieval_api/helm`.

## Cấu hình (env, prefix `FRA_`)

| Var | Default | Ghi chú |
|-----|---------|---------|
| `FRA_FEAST_REPO_PATH` | `feature_repo` | Đường dẫn Feast repo được bake. |
| `FRA_FEATURE_VIEW` | `customer_total_orders_90d` | Online feature view. |
| `FRA_FEATURES` | `total_orders_90d,total_amount_90d` | Thứ tự input của model. |
| `FRA_INFERENCE_URL` | *(chưa set)* | URL predict KServe; chưa set → chỉ trả feature. |
| `FEAST_PG_HOST` / `FEAST_PG_PORT` | qua chart | Postgres (registry DB `feast`). |
| `FEAST_REDIS_CONNECTION` | qua chart | Redis online store. |
| `POSTGRES_USER/PASSWORD/DB` | qua Secret | `postgres-credentials`. |

## Testing

`uv run pytest` (trong `services/feature_retrieval_api/`). 23 test, **coverage 98%**, dùng fixture +
fake (không cần infra live): hành vi route, readiness 503, equivalence-partitioning/boundary trên
`customer_id`, degradation inference on/off/error, và unit test mock `FeatureService`/`InferenceClient`.

![Output pytest của feature_retrieval_api: 23 passed, coverage TOTAL 98%](./images/feature_api_tests_coverage.png)

## Load test / SLA (locust)

`loadtest/locustfile.py` load-test đường serving thật (lookup Feast/Redis + inference KServe) dùng
một pool 500 customer id thật lấy mẫu từ bảng gold. Chạy headless và phát ra một báo cáo SLA HTML:

```bash
kubectl port-forward -n ml-serving svc/feature-retrieval-api 8080:80 &
cd services/feature_retrieval_api
uv run locust -f loadtest/locustfile.py --headless \
  -u 50 -r 10 -t 60s --host http://localhost:8080 \
  --html loadtest/feature_api_load_report.html
```

SLA tham chiếu (một replica, 50 user đồng thời, 60s, **0% lỗi**):

| Endpoint | Throughput | p50 | p95 | p99 |
|----------|-----------:|----:|----:|----:|
| `GET /features/{id}` | 37,4 req/s | 160 ms | 590 ms | 750 ms |
| `POST /predict` (kèm inference) | 26,5 req/s | 510 ms | 1800 ms | 2100 ms |
| `GET /healthz` | 13,7 req/s | 24 ms | 180 ms | 250 ms |
| **Tổng** | **77,5 req/s** | 140 ms | 1200 ms | 1900 ms |

Đây là baseline một replica; dưới KEDA HTTP autoscaler, API scale lên tới 5 replica khi có tải —
xem [`autoscaling.md`](autoscaling.md). Báo cáo locust đầy đủ (biểu đồ throughput + latency percentile):

![Báo cáo SLA locust của Feature Retrieval API — thống kê request](./images/loadtest_feature_api_01.png)

![Báo cáo SLA locust của Feature Retrieval API — biểu đồ response time](./images/loadtest_feature_api_02.png)

---

[← Danh mục tài liệu](README.md)
