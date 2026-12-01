# Routing & Gateway — NGINX Ingress

Toàn bộ service hướng người dùng trên nền tảng đều nằm **sau một NGINX Ingress gateway** — không có
gì được truy cập trực tiếp. Gateway định tuyến theo host; riêng với Feature Retrieval Web API nó còn
terminate TLS và áp basic auth + rate limiting.

```
                       ┌───────────────────────── NGINX Ingress (class: nginx) ─────────────────────────┐
  grafana.fraud.local ─┤ →  kps-grafana:80        (dashboard metrics + logs Loki qua Explore)           │
  jaeger.fraud.local  ─┤ →  jaeger-query:16686    (UI distributed traces)                                │
  https://api.fraud.local ─┤ →  feature-retrieval-api:80   [ TLS · basic-auth · rate-limit 5 rps ]       │
                       └────────────────────────────────────────────────────────────────────────────────┘
```

- **Metrics + logs:** Grafana là "một cửa" — dashboard Prometheus và Explore log Loki — chỉ vào
  được qua `grafana.fraud.local`.
- **Traces:** UI Jaeger nằm sau `jaeger.fraud.local`.
- **Web API:** Feature Retrieval API expose thành `api.fraud.local`.
- **Basic auth + rate limit:** một `Secret` htpasswd bảo vệ API (401 khi không có credential) và
  `limit-rps: 5` (burst ×2) đẩy trả tải vượt ngưỡng bằng HTTP 429.
- **Domain + HTTPS:** API có hostname riêng và một TLS certificate; HTTP thường bị redirect 308 sang
  HTTPS.

Vì cluster Kind không map host 80/443, controller là một Service ClusterIP truy cập qua
`kubectl port-forward` (8080→80, 8443→443). Toàn bộ lệnh deploy và kiểm tra — gồm cả kết quả
rate-limit quan sát được `11×200 / 19×429` — nằm trong
[`deploy/nginx_ingress.md`](deploy/nginx_ingress.md).

Credential của API lưu trong `.env` (`GATEWAY_API_USER` / `GATEWAY_API_PASSWORD`, đã gitignore), do
`deploy/nginx_ingress/secrets.sh` tạo — không bao giờ hard-code trong code.

Grafana (metrics + logs) qua `grafana.fraud.local`:

![Grafana truy cập qua NGINX Ingress tại grafana.fraud.local](./images/gateway_grafana.png)

Jaeger UI (traces) qua `jaeger.fraud.local`:

![Jaeger UI truy cập qua NGINX Ingress tại jaeger.fraud.local](./images/gateway_jaeger.png)

Feature Retrieval API qua `https://api.fraud.local` với basic auth + TLS:

![Feature Retrieval API sau gateway: popup basic auth](./images/gateway_web.png)

![Feature Retrieval API sau gateway: trả JSON qua HTTPS](./images/gateway_web_02.png)

---

[← Danh mục tài liệu](README.md)
