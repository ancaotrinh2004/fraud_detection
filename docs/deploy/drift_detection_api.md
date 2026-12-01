# Triển khai Drift Detection API

Triển khai Drift Detection API lên cluster Kind từ đầu. Service là một app FastAPI async score drift
feature bằng PSI; xem [`drift_detection_api.md`](../drift_detection_api.md) cho bản thân API.

## Mục đích

Phục vụ điểm drift thời gian thực tại `POST /drift` trong namespace `ml-serving`, deploy bằng Helm
dùng rolling update và auto fallback `--atomic`.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy (`kubectl config current-context` = `kind-fraud-detection`).
- Docker + `kind` CLI + Helm 3 + `uv` trên host.
- Namespace `ml-serving` (tạo ở Bước 3 nếu thiếu).
- Không cần Secret — drift baseline là một `reference_profile.json` **đã baked** (khác Feature
  Retrieval API, service này không query database lúc runtime).

## Các bước triển khai

Đặt biến chung:
```bash
CLUSTER=fraud-detection
NS=ml-serving
RELEASE=drift-detection-api
IMAGE=fraud/drift-detection-api:0.1.0
SRC_DIR=services/drift_detection_api
CHART_DIR=deploy/drift_detection_api/helm
```

**Bước 1 — Xuất `requirements.txt` từ uv** (`--color never` để tránh ANSI làm hỏng pip trong
Docker):
```bash
( cd "$SRC_DIR" && uv export --no-dev --no-emit-project --no-hashes --color never \
    --format requirements-txt > requirements.txt )
```

**Bước 2 — Build image multi-stage** (~230 MB runtime) và load vào Kind:
```bash
DOCKER_BUILDKIT=1 docker build -t "$IMAGE" "$SRC_DIR"
kind load docker-image "$IMAGE" --name "$CLUSTER"
```

**Bước 3 — Deploy qua Helm** (rolling update + `--atomic` auto fallback). Không cần Secret vì
baseline là `reference_profile.json` đã baked:
```bash
helm upgrade --install "$RELEASE" "$CHART_DIR" \
  --namespace "$NS" --create-namespace \
  --atomic --timeout 3m --set image.tag=0.1.0
```

## Các value chính (`deploy/drift_detection_api/helm/values.yaml`)

| Key | Value | Ghi chú |
|-----|-------|---------|
| `replicaCount` | `2` | Hai pod cho headroom rolling-update. |
| `image.pullPolicy` | `IfNotPresent` | Image kind-loaded; không pull. |
| `rollingUpdate.maxUnavailable` | `0` | Rollout zero-downtime. |
| `rollingUpdate.maxSurge` | `1` | Một pod thêm khi rollout. |
| `drift.psiWarn` / `drift.psiAlert` | `0.1` / `0.25` | Ngưỡng PSI → env `DDA_PSI_*`. |
| `probes.livenessPath` / `readinessPath` | `/healthz` / `/readyz` | Probe k8s. |

## Kiểm tra

```bash
kubectl get pods -n ml-serving -l app.kubernetes.io/name=drift-detection-api
# mong đợi: 2/2 Running

kubectl port-forward -n ml-serving svc/drift-detection-api 8081:80 &
curl -s localhost:8081/healthz
curl -s localhost:8081/readyz
curl -s localhost:8081/reference
```

PSI là một thống kê theo **window** — score một batch thực tế (hàng trăm dòng), không phải 2–3 giá
trị, nếu không các bin reference rỗng làm phồng điểm. Lấy mẫu một window thật từ bảng gold và một
bản đã dịch chuyển để thể hiện cả hai nhánh:

```bash
# Window STABLE: 500 dòng thật lấy từ bảng feature gold -> PSI ~0.01, stable.
kubectl exec -n data-platform deploy/postgres -- bash -lc \
 'psql -U "$POSTGRES_USER" -d fraud_warehouse -tAc "SELECT json_build_object(
    '"'"'observations'"'"', json_agg(json_build_object(
    '"'"'total_orders_90d'"'"', total_orders_90d,
    '"'"'total_amount_90d'"'"', round(total_amount_90d,2))))
  FROM (SELECT total_orders_90d,total_amount_90d
        FROM gold.feat_customer_total_orders_90d ORDER BY random() LIMIT 500) t;"' \
 > stable_window.json
curl -s -XPOST localhost:8081/drift -H 'content-type: application/json' \
  --data-binary @stable_window.json     # -> {"drifted":false,"status":"stable",...}

# Window DRIFTED: dịch chuyển mẫu đó (orders+3, amount x2.2) -> significant_drift.
python3 -c "import json;o=json.load(open('stable_window.json'))['observations'];\
json.dump({'observations':[{'total_orders_90d':x['total_orders_90d']+3,\
'total_amount_90d':round(x['total_amount_90d']*2.2,2)} for x in o]},open('drift_window.json','w'))"
curl -s -XPOST localhost:8081/drift -H 'content-type: application/json' \
  --data-binary @drift_window.json       # -> {"drifted":true,"status":"significant_drift",...}
```

Quan sát live (2026-07-08): window stable PSI `orders 0.0125 / amount 0.0149` → `stable`; window
drifted PSI `orders 6.68 / amount 0.72` → `significant_drift`.

## Minh chứng rolling update + auto fallback

Rolling update — chạy lại Helm, theo dõi pod surge thay thế pod cũ từng cái một với zero
unavailable:

```bash
kubectl rollout restart deployment/drift-detection-api -n ml-serving
kubectl rollout status  deployment/drift-detection-api -n ml-serving
kubectl get rs -n ml-serving -l app.kubernetes.io/name=drift-detection-api
```

Auto fallback — deploy một tag image cố tình lỗi với `--atomic` và quan sát Helm rollback về
revision tốt trước đó:

```bash
helm upgrade drift-detection-api deploy/drift_detection_api/helm \
  -n ml-serving --atomic --timeout 90s --set image.tag=does-not-exist || true
helm history drift-detection-api -n ml-serving   # release tốt cuối vẫn DEPLOYED
```

## Gỡ cài đặt và rollback

```bash
helm rollback drift-detection-api -n ml-serving        # về revision trước
helm uninstall drift-detection-api -n ml-serving        # gỡ bỏ
```

## Xử lý sự cố

- **Pod không Ready / `/readyz` 503**: `reference_profile.json` đã baked bị thiếu hoặc không có
  feature. Xác nhận nó được `COPY` vào image (`kubectl exec ... -- ls /app`) và `DDA_REFERENCE_PATH`
  trỏ tới nó.
- **`ImagePullBackOff`**: image chưa được load vào Kind — chạy lại Bước 2 (`kind load docker-image`)
  và giữ `pullPolicy: IfNotPresent`.
- **`connection refused` tới Service sau khi reboot host**: kube-proxy stale — restart kube-proxy
  trên mọi node (xem ghi chú reboot trong runbook).

---

[← Danh mục tài liệu](../README.md)
