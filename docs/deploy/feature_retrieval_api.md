# Triển khai Feature Retrieval API

Deploy Feature Retrieval API (async) lên cluster Kind `fraud-detection`, namespace `ml-serving`
(cạnh Redis + MLflow), qua Helm với rolling update và auto fallback `--atomic`. Doc service:
[`feature_retrieval_api.md`](../feature_retrieval_api.md).

## Mục đích

Phục vụ feature online theo customer id (từ Feast/Redis) và chuyển tiếp tới inference engine. Chạy
như một Deployment 2 replica sau một Service ClusterIP.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy; `ml-serving` có **Redis** chạy ([`redis.md`](redis.md))
  và **SQL registry** của Feast đã apply (DB `feast`, [`feature_store.md`](../feature_store.md)) với online store đã
  materialize (`dbsize > 0`).
- Secret `postgres-credentials` truy cập được (được copy vào `ml-serving` ở Bước 3 nếu thiếu).
- `docker`, `kind`, `kubectl`, `helm`, `uv` trên PATH.

## Các bước triển khai

Đặt biến chung:
```bash
CLUSTER=fraud-detection
NS=ml-serving
RELEASE=feature-retrieval-api
IMAGE=fraud/feature-retrieval-api:0.1.0
SRC_DIR=services/feature_retrieval_api
CHART_DIR=deploy/feature_retrieval_api/helm
```

**Bước 1 — Xuất `requirements.txt` từ uv** (không dev, không hashes; `--color never` để tránh ANSI
làm hỏng pip trong Docker):
```bash
( cd "$SRC_DIR" && uv export --no-dev --no-emit-project --no-hashes --color never \
    --format requirements-txt > requirements.txt )
```

**Bước 2 — Build image và load vào Kind:**
```bash
DOCKER_BUILDKIT=1 docker build -t "$IMAGE" "$SRC_DIR"
kind load docker-image "$IMAGE" --name "$CLUSTER"
```

**Bước 3 — Đảm bảo Secret `postgres-credentials` tồn tại trong `ml-serving`.** Secret có phạm vi
namespace, nên copy Secret nền tảng sang `ml-serving` nếu chưa có:
```bash
kubectl get secret postgres-credentials -n "$NS" >/dev/null 2>&1 || \
kubectl get secret postgres-credentials -n data-platform -o yaml \
  | sed "s/namespace: data-platform/namespace: ${NS}/" \
  | grep -v -E '^\s*(resourceVersion|uid|creationTimestamp|selfLink):' \
  | kubectl apply -n "$NS" -f -
```

**Bước 4 — Deploy qua Helm** (rolling update + `--atomic` auto fallback). `--atomic` = nếu pod mới
không bao giờ Ready, Helm **tự rollback** về release tốt trước đó:
```bash
helm upgrade --install "$RELEASE" "$CHART_DIR" \
  --namespace "$NS" --create-namespace \
  --atomic --timeout 3m --set image.tag=0.1.0
```

## Các value chính (`deploy/feature_retrieval_api/helm/values.yaml`)

| Key | Default | Ý nghĩa |
|-----|---------|---------|
| `replicaCount` | `2` | Số pod sau Service. |
| `rollingUpdate.maxSurge` / `maxUnavailable` | `1` / `0` | Rollout không downtime. |
| `feast.redisConnection` | `redis.ml-serving.svc.cluster.local:6379` | Online store. |
| `feast.pgHost` | `postgres.data-platform.svc.cluster.local` | Registry (DB `feast`). |
| `inference.url` | `""` | URL predict KServe (set khi serving đã tồn tại). |

## Kiểm tra

```bash
kubectl get pods -n ml-serving -l app.kubernetes.io/name=feature-retrieval-api
# mong đợi: 2/2 Running

kubectl port-forward -n ml-serving svc/feature-retrieval-api 8080:80
curl -s localhost:8080/healthz               # {"status":"ok"}
curl -s localhost:8080/readyz                # {"status":"ok","detail":"feature store reachable"}
curl -s localhost:8080/features/CUST_82268   # {"customer_id":"CUST_82268","features":{...},"found":true}
curl -s -XPOST localhost:8080/predict -H 'content-type: application/json' \
     -d '{"customer_id":"CUST_82268"}'        # inference_available=false cho tới khi KServe lên
```

## Minh chứng rolling update + auto fallback

Rolling update (bump tag / một value rồi chạy lại Helm), theo dõi pod surge thay thế pod cũ từng cái
một với zero unavailable:

```bash
kubectl rollout status deployment/feature-retrieval-api -n ml-serving
kubectl get rs -n ml-serving -l app.kubernetes.io/name=feature-retrieval-api
```

Auto fallback: deploy một tag image cố tình lỗi với `--atomic` và quan sát Helm rollback về revision
tốt trước đó:

```bash
helm upgrade feature-retrieval-api deploy/feature_retrieval_api/helm \
  -n ml-serving --atomic --timeout 90s --set image.tag=does-not-exist || true
helm history feature-retrieval-api -n ml-serving   # release cuối vẫn DEPLOYED
```

## Gỡ cài đặt và rollback

```bash
helm rollback feature-retrieval-api -n ml-serving        # về revision trước
helm uninstall feature-retrieval-api -n ml-serving       # gỡ bỏ
```

## Xử lý sự cố

- **Pod không Ready / `/readyz` 503**: Feast không tới được Redis hoặc registry DB `feast`. Kiểm tra
  Service `redis` trong `ml-serving` và Secret `postgres-credentials` tồn tại trong namespace
  (`kubectl get secret -n ml-serving`).
- **`connection refused` tới Service sau khi reboot host**: kube-proxy stale — restart kube-proxy
  trên mọi node (xem ghi chú reboot trong runbook).
- **`/features/{id}` trả `found=false` cho id đã biết**: online store chưa materialize — chạy DAG
  Feast `materialize_offline_to_online`.

---

[← Danh mục tài liệu](../README.md)
