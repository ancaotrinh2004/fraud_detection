# Triển khai Fraud Inference trên KServe

Phục vụ model `fraud-xgboost` đã đăng ký MLflow trên KServe dùng ServingRuntime **xgboost** có sẵn,
khai báo bằng **KServe Python SDK**. Predictor nói protocol KServe v1 mà `/predict` của Feature
Retrieval API đã gọi.

## Mục đích

Biến model đã đăng ký thành một endpoint prediction live trong `ml-serving`:
`POST /v1/models/fraud-xgboost:predict` → `{"predictions": [P(fraud), ...]}`.

## Điều kiện tiên quyết

- cert-manager + KServe đã cài ([`cert_manager.md`](cert_manager.md), [`kserve.md`](kserve.md)).
- MLflow chạy trong `ml-serving` với `fraud-xgboost` đã đăng ký ([`mlflow.md`](mlflow.md)).
- MinIO trong `data-platform`; Secret `mlflow-credentials` trong `ml-serving` (`AWS_ACCESS_KEY_ID` /
  `AWS_SECRET_ACCESS_KEY` cho MinIO).
- `uv` trên host (chạy script KServe SDK).

## Vì sao có bước "publish"

Runtime xgboost của KServe nạp một file booster thô tên `model.bst`. MLflow lưu model như một thư
mục MLflow mà booster là `model.ubj`, cái mà runtime không phát hiện. Bước 2 chạy một Job một-lần
(`publish_model.py`) nạp `models:/fraud-xgboost/1`, trích booster, và upload nó thành
`s3://mlflow/kserve/fraud-xgboost/model.bst` — một vị trí serving ổn định tách khỏi path run-specific
của MLflow (một bước model-promotion chuẩn). Xác suất được giữ nguyên vì `predict` của booster trả
`P(fraud)` cho `binary:logistic` (đã kiểm: `0.071` cho khách hợp lệ, `0.9998` cho khách giống gian
lận).

## Các bước triển khai

Đặt biến chung:
```bash
NS=ml-serving
HERE=deploy/inference_kserve
MINIO_ENDPOINT=minio.data-platform.svc.cluster.local:9000
```

**Bước 1 — S3 access cho storage-initializer của KServe.** Tạo ServiceAccount và gắn config endpoint
S3 dưới dạng annotation trên Secret creds (không hiển thị giá trị):
```bash
kubectl apply -f "$HERE/serviceaccount.yaml"
kubectl annotate secret mlflow-credentials -n "$NS" --overwrite \
  serving.kserve.io/s3-endpoint="$MINIO_ENDPOINT" \
  serving.kserve.io/s3-usehttps="0" \
  serving.kserve.io/s3-verifyssl="0" \
  serving.kserve.io/s3-region="us-east-1"
```

**Bước 2 — Promote booster đã đăng ký lên MinIO thành model.bst (Job một-lần):**
```bash
kubectl create configmap publish-model-script -n "$NS" \
  --from-file=publish_model.py="$HERE/publish_model.py" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl delete job publish-fraud-xgboost -n "$NS" --ignore-not-found
kubectl apply -f "$HERE/publish_model_job.yaml"
kubectl wait --for=condition=complete job/publish-fraud-xgboost -n "$NS" --timeout=300s
kubectl logs job/publish-fraud-xgboost -n "$NS" | tail -5
```

**Bước 3 — Tạo InferenceService qua KServe SDK.** `create_isvc.py` dựng một
`V1beta1InferenceService` có kiểu (RawDeployment, runtime xgboost, `storageUri`) và apply qua
`KServeClient`, chờ đến khi Ready:
```bash
( cd "$HERE" && uv run python create_isvc.py )
```

**Bước 4 — Xem InferenceService + pod predictor:**
```bash
kubectl get inferenceservice fraud-xgboost -n "$NS"
kubectl get pods -n "$NS" -l serving.kserve.io/inferenceservice=fraud-xgboost
```

## Kiểm tra

```bash
kubectl get inferenceservice fraud-xgboost -n ml-serving
# mong đợi: READY = True, URL đã điền
kubectl get pods -n ml-serving -l serving.kserve.io/inferenceservice=fraud-xgboost
# mong đợi: fraud-xgboost-predictor-... 1/1 Running (initContainer: storage-initializer)

kubectl port-forward -n ml-serving svc/fraud-xgboost-predictor 8082:80 &
# tx hợp lệ vs giống gian lận — header Content-Type JSON là BẮT BUỘC (xem ghi chú).
curl -s localhost:8082/v1/models/fraud-xgboost:predict \
  -H 'Content-Type: application/json' \
  -d '{"instances":[[3.0,90.0],[15.0,2700.0]]}'
# -> {"predictions":[0.0708..., 0.9998...]}
```

> **Gotcha — luôn gửi `Content-Type: application/json`.** `curl -d` mặc định
> `application/x-www-form-urlencoded`; thiếu header JSON thì xgbserver parse một body rỗng và fail
> (`v0.13.0`: crash mờ ám `XGDMatrixGetStrFeatureInfo ... has already been disposed`; `v0.14.x`: một
> lỗi rõ hơn `Not supported type for data.NoneType`). Feature Retrieval API gửi JSON qua httpx nên
> `/predict` của nó không bị ảnh hưởng.

## Đấu nối Feature Retrieval API

Trỏ Feature Retrieval API tới predictor và redeploy, để `/predict` trả điểm thật:

```bash
helm upgrade feature-retrieval-api deploy/feature_retrieval_api/helm -n ml-serving \
  --reuse-values \
  --set inference.url=http://fraud-xgboost-predictor.ml-serving.svc.cluster.local/v1/models/fraud-xgboost:predict
curl -s -XPOST localhost:8080/predict -H 'content-type: application/json' \
  -d '{"customer_id":"CUST_82268"}'
# -> giờ có thêm "prediction": <P(fraud)>, "inference_available": true
```

Đã verify end-to-end (2026-07-08, Feast online → KServe):
`CUST_82268` (3 orders, $91.32) → `prediction 0.120, is_fraud false`;
`CUST_11126` (6 orders, $195.01) → `prediction 0.625, is_fraud true`.

> Online store Feast (Redis) không bền — nếu pod restart làm rỗng nó, chạy lại `feast materialize`
> đầy đủ để `/predict` tìm lại được feature (xem [`redis.md`](redis.md)).

## Gỡ cài đặt và rollback

```bash
kubectl delete inferenceservice fraud-xgboost -n ml-serving
kubectl delete job publish-fraud-xgboost -n ml-serving --ignore-not-found
kubectl delete configmap publish-model-script -n ml-serving --ignore-not-found
```

## Xử lý sự cố

- **Predictor `storage-initializer` CrashLoop / 403**: creds/endpoint MinIO sai. Kiểm tra annotation
  `serving.kserve.io/s3-*` trên `mlflow-credentials` và rằng `kserve-sa` liệt kê Secret đó.
- **`model.bst not found`**: publish Job chưa upload — kiểm tra
  `kubectl logs job/publish-fraud-xgboost -n ml-serving`.
- **ISVC không Ready**: `kubectl describe inferenceservice fraud-xgboost -n ml-serving`; thiếu
  ClusterServingRuntime `kserve-xgbserver` nghĩa là KServe chưa cài xong (xem [`kserve.md`](kserve.md)).

---

[← Danh mục tài liệu](../README.md)
