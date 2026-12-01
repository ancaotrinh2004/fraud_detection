# Fraud Inference Serving — KServe

Model `fraud-xgboost` đã train và đăng ký trong MLflow được phục vụ cho scoring thời gian thực bởi
**KServe** ở chế độ RawDeployment, khai báo bằng **KServe Python SDK**. Đường serving là một
**custom KServe predictor** (`kserve.Model`) nạp model **qua MLflow registry**, nên version được
phục vụ do config/alias chọn — không cần re-publish, không rebuild image. Đây là điểm cuối của
đường ML: feature online (Feast) → predictor (KServe) → xác suất gian lận.

## Kiến trúc

```
MLflow Registry (fraud-xgboost, versions/aliases; MinIO proxied artifacts)
        │  nạp lúc startup: mlflow.xgboost.load_model("models:/fraud-xgboost/<version|@alias>")
        │  (env INF_MODEL_VERSION / INF_MODEL_ALIAS — chỉ MLFLOW_TRACKING_URI, không cần S3 creds)
        ▼
InferenceService "fraud-predictor" (RawDeployment)  ── KServe SDK: create_isvc.py --container-image
  = Deployment + Service, container: fraud/inference-predictor (server kserve.Model của ta)
        ▲
        │ KServe v1: POST /v1/models/fraud-predictor:predict {"instances":[[...]]}
Feature Retrieval API /predict ──────────────────────────────────────────────┘
```

## Quyết định thiết kế

- **RawDeployment, không Serverless** — trên Kind ta tránh stack Knative/Istio; InferenceService
  là một Deployment + Service thuần ([`kserve.md`](deploy/kserve.md)).
- **Custom predictor nạp qua MLflow** — `services/inference_predictor/` subclass `kserve.Model`;
  `load()` kéo `models:/fraud-xgboost/<version>` từ registry và `predict()` trả `predict_proba` →
  `P(fraud)` thật. Chọn version là thay đổi env (`INF_MODEL_VERSION`) hoặc **alias** MLflow
  (`INF_MODEL_ALIAS`) + restart pod — không re-publish, không rebuild. Chính điều này khiến model
  versioning dễ vận hành.
- **KServe SDK để khai báo** — `deploy/inference_kserve/create_isvc.py --container-image ...` dựng
  một `V1beta1InferenceService` custom-container có kiểu và apply bằng `KServeClient` (create/replace
  idempotent + `wait_isvc_ready`).
- **MLflow artifacts proxied** — predictor chỉ cần `MLFLOW_TRACKING_URI`; MLflow server stream
  artifact từ MinIO, nên không có S3 credential nằm trong predictor ([`mlflow.md`](deploy/mlflow.md)).

## Contract

| | |
|---|---|
| Endpoint | `POST /v1/models/fraud-predictor:predict` (KServe v1) |
| Request | `{"instances": [[total_orders_90d, total_amount_90d], ...]}` |
| Response | `{"predictions": [P(fraud), ...]}` |
| Thứ tự feature | `total_orders_90d`, `total_amount_90d` |

Xác suất đã kiểm chứng: `[3, 90] → 0.071` (hợp lệ), `[15, 2700] → 0.9998` (giống gian lận).
Deploy guide: [`inference_predictor.md`](deploy/inference_predictor.md).

## Phương án thay thế: built-in xgboost runtime (publish `model.bst`)

ServingRuntime **xgboost** có sẵn của KServe có thể phục vụ model mà không cần container tùy biến:
một Job một-lần promote booster đã đăng ký lên `s3://mlflow/kserve/fraud-xgboost/model.bst` và
InferenceService phục vụ nó (`create_isvc.py --model-format xgboost`, guide
[`inference_kserve.md`](deploy/inference_kserve.md)). Nó chạy được và trả xác suất, nhưng model được phục vụ là một
**bản copy artifact tĩnh** — version mới cần re-publish. Ta ưu tiên custom predictor vì nó nạp
live từ registry, nên versioning là thay đổi config/alias. Các script xgboost-runtime được giữ làm
phương án thay thế có tài liệu.

## Phương án từng cân nhắc: MLflow runtime (theo hướng dẫn MLflow của KServe)

KServe cũng có tài liệu phục vụ model MLflow với `modelFormat: mlflow` + `protocolVersion: v2`
trên runtime **MLServer** `mlserver_mlflow`
([KServe MLflow guide](https://kserve.github.io/website/docs/model-serving/predictive-inference/frameworks/mlflow)).
Đường đó trỏ `storageUri` thẳng vào artifact registry — **không bước publish `model.bst`**. Ta đã
đánh giá nó (`create_isvc.py` hỗ trợ: `--model-format mlflow --protocol-version v2`, storageUri
`s3://mlflow/1/models/m-.../artifacts`) và chọn xgboost runtime thay thế, vì hai lý do cụ thể trên
stack này:

1. **Lệch version runtime.** `kserve-mlserver` của KServe v0.13 ship `seldonio/mlserver:1.3.2`, mà
   MLflow bundle trong đó quá cũ để parse một model log bởi **MLflow 3.14** — predictor của nó
   crash-loop với `TypeError: __init__() got an unexpected keyword argument 'required'` (schema
   signature mới hơn). Phục vụ nó sẽ cần bump image MLServer lên bản có MLflow khớp 3.14.
2. **Label, không phải xác suất.** MLflow runtime của MLServer gọi `pyfunc.predict` của model, mà
   với `XGBClassifier` của ta trả về **class label 0/1** (đã kiểm chứng thực nghiệm), không phải
   `P(fraud)`. Một điểm gian lận cần xác suất, mà xgboost runtime trả trực tiếp (`booster.predict`
   cho `binary:logistic`). Lấy xác suất qua MLflow sẽ cần re-log model với
   `pyfunc_predict_fn="predict_proba"` trong training pipeline.

Runtime xgboost-native tránh cả hai: nó đọc booster `model.ubj` bền theo version và trả xác suất
qua protocol KServe **v1** mà Feature Retrieval API dùng. Việc publish booster một-lần là cái giá
nhỏ cho sự bền đó.

## Kết nối với phần còn lại của nền tảng

- **Feature Retrieval API** post các feature online nó kéo từ Feast tới endpoint này; `inference.url`
  được set lúc deploy ([`inference_kserve.md`](deploy/inference_kserve.md)). Xem
  [`feature_retrieval_api.md`](feature_retrieval_api.md).
- **Autoscaling** scale Deployment predictor (KEDA) theo request rate — xem
  [`autoscaling.md`](autoscaling.md).

---

[← Danh mục tài liệu](README.md)
