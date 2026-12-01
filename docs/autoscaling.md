# Autoscaling — KEDA request-rate

Cả hai Web API request/response autoscale theo **HTTP request rate** bằng **KEDA** + **KEDA HTTP
Add-on**. Deploy/redeploy: [`deploy/keda.md`](deploy/keda.md).

## Vì sao dùng request rate (không phải CPU)

Với một Web API, tín hiệu tải trung thực nhất là số request đang đến, không phải CPU. KEDA HTTP
Add-on đo request rate inbound thực tế tại một interceptor proxy và expose cho KEDA dưới dạng
external metric — không cần Prometheus hay metrics-server. Scale theo CPU/memory chỉ là proxy gián
tiếp cho tải và sẽ cần metrics-server (trên Kind cần `--kubelet-insecure-tls`).

## Đường dữ liệu

```
client ──Host: <app>.keda──▶ keda-add-ons-http-interceptor-proxy :8080
                                     │  (đếm request rate; forward)
                                     ▼
                        Service <app>:80 ──▶ pod <app> (1..5)
                                     ▲
   KEDA external-scaler đọc request-rate của interceptor ──┘
   KEDA render HTTPScaledObject → ScaledObject → HPA "keda-hpa-<app>"
```

## Các scaler

| API | HTTPScaledObject | min→max | target |
|-----|------------------|---------|--------|
| Feature Retrieval | `feature-retrieval-api` | 1 → 5 | 20 req/s mỗi replica |
| Drift Detection | `drift-detection-api` | 1 → 5 | 20 req/s mỗi replica |

Manifest: `deploy/keda/httpscaledobject_*.yaml`. Mỗi cái render thành một HPA `keda-hpa-<app>`
(min 1, max 5) điều khiển bởi metric request-rate `external`.

## Hành vi đã minh chứng

Tải được đẩy in-cluster qua interceptor (`deploy/keda/loadtest.sh <app>`):

| API | Quan sát |
|-----|----------|
| feature-retrieval-api | request rate ~670/s → replicas **2 → 4 → 5** |
| drift-detection-api | request rate ~780/s → replicas **2 → 4 → 5** |

Sau khi ngừng tải, request rate về 0 và mỗi Deployment scale về `min=1` khi hết cooldown
(`scaledownPeriod` + HPA stabilization).

## Ghi chú

- Traffic production sẽ tới interceptor qua NGINX Ingress (xem [`gateway.md`](gateway.md)); cho
  demo ta gửi header `Host: <app>.keda` trực tiếp tới Service interceptor.
- KServe predictor (`fraud-predictor`) có HPA riêng từ KServe; scale inference engine theo request
  rate là bước tiếp theo (Service predictor của nó có thể đứng trước cùng HTTP Add-on hoặc dùng
  một KEDA prometheus/cpu trigger).

---

[← Danh mục tài liệu](README.md)
