# Triển khai NGINX Ingress Gateway

Triển khai API gateway từ đầu.

## Mục đích

Một **NGINX Ingress** gateway duy nhất đứng trước các service hướng người dùng của nền tảng để
không gì bị truy cập trực tiếp:

| # | Service | Host | Backend |
|---|---------|------|---------|
| 1 | Metrics service sau gateway | `grafana.fraud.local` | `kps-grafana` (observability) |
| 2 | Logs service sau gateway | `grafana.fraud.local` (Explore → Loki) | `kps-grafana` |
| 3 | Traces service sau gateway | `jaeger.fraud.local` | `jaeger-query` (observability) |
| 4 | Feature-retrieval API sau gateway | `api.fraud.local` | `feature-retrieval-api` (ml-serving) |
| 5 | Basic auth + rate limit cho Web API | `api.fraud.local` | htpasswd + `limit-rps` |
| 6 | Domain + HTTPS cho Web API | `https://api.fraud.local` | TLS secret |

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy; Helm 3.
- Các backend Service đã deploy: `kps-grafana` + `jaeger-query` (`docs/deploy/observability_*.md`)
  và `feature-retrieval-api` ([`feature_retrieval_api.md`](feature_retrieval_api.md)).
- `openssl` trên host (cho htpasswd hash + self-signed cert).

> **Ghi chú Kind:** cluster này được tạo KHÔNG có host port mapping cho 80/443 và không có label
> `ingress-ready`, nên controller chạy như một Service **ClusterIP** và được tới từ host qua
> `kubectl port-forward` (bên dưới). Mọi thứ gateway làm đều hoạt động y hệt sau port-forward.

## Cấu hình

- `deploy/nginx_ingress/values.yaml` — Helm values ingress-nginx: `controller.service.type=ClusterIP`,
  IngressClass `nginx` đặt làm **default**, admission webhook + metrics tắt (nhẹ cho cluster đang
  tải), `limit-req-status-code: 429`.
- `deploy/nginx_ingress/ingress_grafana.yaml`, `ingress_jaeger.yaml` — route theo host trong
  namespace `observability`.
- `deploy/nginx_ingress/ingress_feature_api.yaml` — route Web API trong `ml-serving` với annotation:
  `auth-type: basic` + `auth-secret`, `limit-rps: "5"` + `limit-burst-multiplier: "2"`,
  `ssl-redirect: "true"`, và một block `tls`.
- `deploy/nginx_ingress/secrets.sh` — tạo `feature-api-basic-auth` (htpasswd) và `feature-api-tls`
  (self-signed cert cho `api.fraud.local`). Credential đến từ environment / `.env`, không bao giờ
  hard-code, và **không được in ra**.

## Các bước triển khai

Đặt biến chung:
```bash
CHART_VERSION=4.11.3        # controller v1.11.3 — tương thích k8s 1.27
NAMESPACE=ingress-nginx
RELEASE=ingress-nginx
```

**Bước 1 — Cài ingress controller.** Thêm helm repo rồi cài chart đã ghim version, `--wait` để chờ
controller sẵn sàng:
```bash
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
helm repo update ingress-nginx
helm upgrade --install "$RELEASE" ingress-nginx/ingress-nginx \
  --namespace "$NAMESPACE" --create-namespace \
  --version "$CHART_VERSION" \
  --values deploy/nginx_ingress/values.yaml --wait --timeout 5m
kubectl -n "$NAMESPACE" rollout status deploy/ingress-nginx-controller --timeout 3m
kubectl get ingressclass    # mong đợi: nginx (default)
```

**Bước 2 — Tạo secret gateway cho Web API** (basic-auth + TLS). Script này đọc/sinh credential và
ghi `GATEWAY_API_*` vào `.env` (không in giá trị ra terminal):
```bash
bash deploy/nginx_ingress/secrets.sh
```

**Bước 3 — Apply các ingress route:**
```bash
kubectl apply -f deploy/nginx_ingress/ingress_grafana.yaml \
              -f deploy/nginx_ingress/ingress_jaeger.yaml \
              -f deploy/nginx_ingress/ingress_feature_api.yaml
```

**Bước 4 — Tới gateway từ host** (Kind không có host 80/443, dùng port-forward):
```bash
kubectl -n ingress-nginx port-forward svc/ingress-nginx-controller 8080:80 8443:443 &
```

**Bước 5 — Map domain về localhost** (một lần), để browser dùng được hostname thật:
```bash
echo "127.0.0.1 grafana.fraud.local jaeger.fraud.local api.fraud.local" | sudo tee -a /etc/hosts
```

URL browser sau Bước 5: `http://grafana.fraud.local:8080`, `http://jaeger.fraud.local:8080`,
`https://api.fraud.local:8443` (chấp nhận self-signed cert).

## Kiểm tra

```bash
kubectl get ingress -A                    # grafana / jaeger / feature-api trên class nginx
U=$(grep '^GATEWAY_API_USER=' .env | cut -d= -f2-)
P=$(grep '^GATEWAY_API_PASSWORD=' .env | cut -d= -f2-)

# UI metrics + logs (Grafana) -> 302 tới /login
curl -s -o /dev/null -w "%{http_code}\n" -H "Host: grafana.fraud.local" http://localhost:8080/
# UI traces (Jaeger) -> 200
curl -s -o /dev/null -w "%{http_code}\n" -H "Host: jaeger.fraud.local" http://localhost:8080/search
# API qua HTTP -> 308 redirect sang HTTPS (item 6)
curl -s -o /dev/null -w "%{http_code}\n" -H "Host: api.fraud.local" http://localhost:8080/healthz
# API không credential -> 401 (item 5, basic auth)
curl -sk -o /dev/null -w "%{http_code}\n" -H "Host: api.fraud.local" https://localhost:8443/healthz
# API có credential -> 200 (item 4 + 6)
curl -sk -o /dev/null -w "%{http_code}\n" -u "$U:$P" -H "Host: api.fraud.local" https://localhost:8443/healthz
# rate limit (item 5): bắn 30 request nhanh -> lẫn 200 và 429
for i in $(seq 1 30); do curl -sk -o /dev/null -w "%{http_code}\n" -u "$U:$P" \
  -H "Host: api.fraud.local" https://localhost:8443/healthz & done; wait | sort | uniq -c
```

Quan sát 2026-07-14: Grafana `302`, Jaeger `200`, API HTTP `308→https`, no-auth `401`, with-auth
`200`, rate-limit burst `11×200 / 19×429`.

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/nginx_ingress/ingress_grafana.yaml \
               -f deploy/nginx_ingress/ingress_jaeger.yaml \
               -f deploy/nginx_ingress/ingress_feature_api.yaml
kubectl -n ml-serving delete secret feature-api-basic-auth feature-api-tls
helm -n ingress-nginx uninstall ingress-nginx
```

## Xử lý sự cố

- **Ingress `ADDRESS` rỗng** — bình thường với controller ClusterIP trên Kind; routing vẫn hoạt
  động qua pod controller / port-forward.
- **`connection refused` trên 8080/8443** — port-forward đã chết (ví dụ sau khi reboot host); chạy
  lại (Bước 4).
- **API trả `found:false` / feature null** — không phải lỗi gateway; online store Redis bị wipe (node
  restart). Chạy lại `kubectl apply -f deploy/feast/materialize_job.yaml` (xem
  [`feast_stream.md`](feast_stream.md)).
- **429 ngay lập tức cho mọi request** — `limit-rps` theo từng client IP và thấp (5) có chủ đích;
  giảm request rate hoặc tăng `limit-rps` trên ingress.
- **Lỗi webhook khi apply** — validating webhook đã tắt trong values.yaml; nếu bạn bật lại nó, chờ
  `ingress-nginx-admission` Ready trước.

---

[← Danh mục tài liệu](../README.md)
