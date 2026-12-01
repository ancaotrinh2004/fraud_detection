# Triển khai Custom Fraud Predictor trên KServe

Phục vụ `fraud-xgboost` bằng một **KServe custom predictor** (`kserve.Model`) nạp model **qua MLflow
registry** theo version/alias. Đổi version phục vụ là thay đổi config/alias — không re-publish,
không rebuild image. Đây là đường serving chính (runtime xgboost có sẵn trong
[`inference_kserve.md`](inference_kserve.md) là phương án thay thế có tài liệu).

## Mục đích

Expose `POST /v1/models/fraud-predictor:predict` → `{"predictions": [P(fraud), ...]}` trong
`ml-serving`, với version model chọn bằng config của MLflow registry.

## Điều kiện tiên quyết

- cert-manager + KServe đã cài ([`cert_manager.md`](cert_manager.md), [`kserve.md`](kserve.md)).
- MLflow chạy trong `ml-serving` với `fraud-xgboost` đã đăng ký, **proxied artifacts**
  ([`mlflow.md`](mlflow.md)) — predictor chỉ cần `MLFLOW_TRACKING_URI` (không cần S3 creds).
- `uv` + Docker + `kind` trên host.

## Thiết kế

`services/inference_predictor/` là một subclass của `kserve.Model`:

- `load()` → `mlflow.set_tracking_uri(...)` + `mlflow.xgboost.load_model("models:/<name>/<version>")`
  (hoặc `@<alias>`). Nạp qua `mlflow.xgboost` cho ra một `XGBClassifier`, nên `predict()` trả
  `predict_proba` → `P(fraud)` thật (runtime mlflow có sẵn trả label).
- `predict()` phục vụ protocol KServe v1; `ModelServer().start([model])` chạy nó.
- Chọn version điều khiển bằng env (`INF_MODEL_VERSION` / `INF_MODEL_ALIAS` /
  `INF_MODEL_REGISTRY_NAME`, xem `inference_predictor/config.py`).

InferenceService được khai báo bằng **KServe SDK** (`deploy/inference_kserve/create_isvc.py
--container-image ...` → một `V1beta1PredictorSpec` custom-container), RawDeployment mode.

## Các bước triển khai

Đặt biến chung:
```bash
CLUSTER=fraud-detection
NS=ml-serving
NAME=fraud-predictor
IMAGE=fraud/inference-predictor:0.1.0
MODEL_VERSION=1
SRC_DIR=services/inference_predictor
SDK_DIR=deploy/inference_kserve
```

**Bước 1 — Xuất `requirements.txt` từ uv** (`--color never` tránh ANSI làm hỏng pip):
```bash
( cd "$SRC_DIR" && uv export --no-dev --no-emit-project --no-hashes --color never \
    --format requirements-txt > requirements.txt )
```

**Bước 2 — Build image và load vào Kind:**
```bash
DOCKER_BUILDKIT=1 docker build -t "$IMAGE" "$SRC_DIR"
kind load docker-image "$IMAGE" --name "$CLUSTER"
```

**Bước 3 — Tạo InferenceService custom-container qua KServe SDK.** Không cần ServiceAccount S3:
predictor nạp qua MLflow proxied artifacts (chỉ `MLFLOW_TRACKING_URI`). Version model chọn bằng
`INF_MODEL_VERSION`:
```bash
( cd "$SDK_DIR" && uv run python create_isvc.py \
    --name "$NAME" --namespace "$NS" \
    --container-image "$IMAGE" \
    --model-registry-name fraud-xgboost \
    --model-version "$MODEL_VERSION" )
```

## Kiểm tra

```bash
kubectl get isvc fraud-predictor -n ml-serving           # READY = True
kubectl get pods -n ml-serving -l serving.kserve.io/inferenceservice=fraud-predictor

kubectl port-forward -n ml-serving svc/fraud-predictor-predictor 8084:80 &
curl -s localhost:8084/v1/models/fraud-predictor:predict \
  -H 'Content-Type: application/json' \
  -d '{"instances":[[3.0,90.0],[15.0,2700.0]]}'
# -> {"predictions":[0.0708..., 0.9998...]}
```

> Gửi `Content-Type: application/json` — `curl -d` mặc định form-urlencoded và server sẽ từ chối.

## Đổi version model phục vụ (không rebuild/republish)

```bash
# theo version
kubectl set env deployment/fraud-predictor-predictor -n ml-serving INF_MODEL_VERSION=2
# hoặc theo alias MLflow (promote trong registry, rồi trỏ predictor tới alias)
kubectl set env deployment/fraud-predictor-predictor -n ml-serving \
  INF_MODEL_VERSION- INF_MODEL_ALIAS=champion
kubectl rollout restart deployment/fraud-predictor-predictor -n ml-serving
```

## Đấu nối Feature Retrieval API

```bash
helm upgrade feature-retrieval-api deploy/feature_retrieval_api/helm -n ml-serving \
  --reuse-values \
  --set inference.url=http://fraud-predictor-predictor.ml-serving.svc.cluster.local/v1/models/fraud-predictor:predict
```

Đã verify end-to-end (Feast online → custom predictor): `CUST_82268` → `prediction 0.120, is_fraud
false`; `CUST_11126` → `prediction 0.625, is_fraud true`.

## Gỡ cài đặt và rollback

```bash
kubectl delete inferenceservice fraud-predictor -n ml-serving
```

## Xử lý sự cố

- **Predictor CrashLoop lúc load**: MLflow không tới được hoặc version/alias không tồn tại. Kiểm tra
  `kubectl logs deploy/fraud-predictor-predictor -n ml-serving` và rằng
  `INF_MODEL_VERSION`/`INF_MODEL_ALIAS` resolve được trong registry.
- **`/predict` `found:false`**: online store Feast (Redis) bị wipe khi pod restart — chạy lại
  `feast materialize` đầy đủ ([`redis.md`](redis.md)).
- **`connection refused` sau khi reboot host**: kube-proxy stale — restart nó trên mọi node.

---

[← Danh mục tài liệu](../README.md)
