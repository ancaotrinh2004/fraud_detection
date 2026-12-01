# ML Training Pipeline — Kubeflow

Pipeline này biến notebook training thủ công ([`ml_notebook.md`](ml_notebook.md)) thành một DAG
container hóa, tái lập được, chạy trên **Kubeflow Pipelines (KFP)** với training **distributed
XGBoost**. So với notebook, nó thêm ba thứ mà môi trường production cần: mỗi bước là một container
cô lập, mô hình được đăng ký vào MLflow registry, và mỗi lần pull dữ liệu training được version
bằng Delta để tái lập. Để deploy chính nền tảng KFP xem [`deploy/kubeflow.md`](deploy/kubeflow.md).

## Hình dạng pipeline

```
load_features → split_data → train_xgboost_distributed → register_to_mlflow
             ↘ version_training_pull            (Delta data versioning)
```

Code: `ml/training_pipeline/pipeline.py` (component Python KFP v2). Mỗi component chạy trong image
`fraud/kfp-trainer:0.1.0`.

| Step | Tương đương trong notebook | Nó làm gì |
|------|----------------------------|-----------|
| `load_features` | bước 1–2 | Point-in-time join của bảng label + feature từ Feast **offline store** (Postgres `gold`), stratified sample → Parquet `Dataset`. |
| `split_data` | bước 3 | Stratified 80/20 train/val split → hai `Dataset` Parquet. |
| `train_xgboost_distributed` | bước 4–5 | **Distributed XGBoost** trên một Dask `LocalCluster` N worker; nạp lại booster vào một `XGBClassifier` portable; evaluate → `Model` (joblib) + KFP `Metrics`. |
| `register_to_mlflow` | (mới) | Log params/metrics + đăng ký một version `fraud-xgboost` mới trong MLflow (proxied artifacts). |
| `version_training_pull` | (mới) | **Data versioning** — MERGE-upsert pull này vào một Delta table trên MinIO; chỉ lưu dòng thay đổi/mới; time travel xem lại trạng thái bảng ở các run trước. |

**Vì sao dùng SQL point-in-time join thay vì Feast SDK.** Notebook lấy feature qua Feast
`get_historical_features`, mà offline store *của* Feast chính là schema Postgres `gold` của nền
tảng. Pipeline đọc thẳng store đó với một point-in-time join tương đương (dòng feature mới nhất
as-of `event_timestamp` của mỗi label). Điều này giữ container training tự chứa (không cần mount
Feast registry/repo) và tránh offline join ~O(n²) của Feast. Feature, timestamp và label là y hệt.

## Distributed training

`train_xgboost_distributed` khởi động một Dask `LocalCluster(n_workers=N)` và train
`xgboost.dask.DaskXGBClassifier` — DMatrix được phân mảnh trên các worker và gradient được
all-reduce. Step log link Dask dashboard và số worker online. Booster distributed sau đó được gắn
vào một `xgboost.XGBClassifier` thuần (xem [Ghi chú](#ghi-chú--gotchas)) để artifact không dính Dask lúc inference và
khớp contract artifact của notebook.

![Log step train-xgboost-distributed trong KFP: Dask cluster workers online = N](./images/logs_distributed_training.png)

## Endpoint & credential (default của pipeline)

| Param | Default | Ghi chú |
|-------|---------|---------|
| `pg_host` / `pg_port` | `postgres.data-platform.svc.cluster.local` / `5432` | Postgres in-cluster. |
| `pg_schema` | `gold` | Schema gold trong DB `fraud_warehouse`. |
| `feature_table` / `label_table` | `feat_customer_total_orders_90d` / `customer_fraud_labels` | Dưới `gold`. |
| `mlflow_uri` | `http://mlflow.ml-serving.svc.cluster.local:5000` | Proxied artifacts. |
| `registered_model` | `fraud-xgboost` | Tên trong MLflow registry. |
| `n_workers` | `2` | Bậc phân tán Dask. |

Credential warehouse được inject vào `load_features` từ k8s Secret **`postgres-credentials`** qua
`kfp.kubernetes.use_secret_as_env` — không bao giờ inline. Bước copy secret đó vào namespace
`kubeflow` nằm trong [`deploy/kubeflow.md`](deploy/kubeflow.md#các-bước-triển-khai) (Bước 6).

## Build image, compile & upload

```bash
# Build image component (multi-stage; runtime chỉ giữ venv + libgomp1 của XGBoost).
docker build -t fraud/kfp-trainer:0.1.0 ml/training_pipeline/
kind load docker-image fraud/kfp-trainer:0.1.0 --name fraud-detection

# Compile với SDK đã ghim (ephemeral, không chạm uv project ml/).
uv run --with kfp==2.7.0 --with kfp-kubernetes==1.2.0 \
    python ml/training_pipeline/pipeline.py          # → pipeline.yaml

# Upload lên KFP đang chạy.
kubectl port-forward -n kubeflow svc/ml-pipeline-ui 8095:80 &
uv run --with kfp==2.7.0 python - <<'PY'
import kfp
c = kfp.Client(host="http://localhost:8095")
c.upload_pipeline("ml/training_pipeline/pipeline.yaml", pipeline_name="fraud-training")
PY
```

Sau đó tạo một run từ KFP UI (`http://localhost:8095` → Pipelines → fraud-training → Create run).
Toàn bộ các step chạy xanh end-to-end:

![KFP UI: run của pipeline fraud-training với load → split → train → register đều thành công](./images/pipeline_training.png)

## Đăng ký model vào MLflow

Step `register_to_mlflow` log params/metrics của run và đăng ký một version `fraud-xgboost` mới.
MLflow dùng **proxied artifacts** — server giữ credential MinIO, client chỉ cần `MLFLOW_TRACKING_URI`.

Experiment run với metrics được log:

![MLflow experiment run của pipeline Kubeflow](./images/mlflow_experiment.png)

Version mới trong Model Registry, do run Kubeflow tạo:

![MLflow Model Registry: các version của fraud-xgboost](./images/model_registry.png)

Artifact của model nằm trên MinIO (được MLflow server proxy):

![Artifact model trên MinIO storage](./images/storage_artifacts.png)

## Ghi chú / gotchas

- Ghim SDK: `kfp==2.7.0` + `kfp-kubernetes==1.2.0`. Bản mới hơn phát ra field
  `SecretAsEnv.optional` mà backend driver 2.2.0 từ chối.
- **Bất tương thích xgboost 2.0.3 × scikit-learn 1.6** ở step train: gọi
  `XGBClassifier.load_model()` dưới sklearn ≥ 1.6 kích hoạt `get_tags()`, nhưng wrapper của xgboost
  2.0.3 ra đời trước protocol `__sklearn_tags__` và ném `AttributeError`. Vì vậy step train gắn
  booster distributed trực tiếp vào một `XGBClassifier` mới (set `_Booster` + `n_classes_ = 2`) thay
  vì round-trip qua `load_model`. Lưu ý `classes_` là property read-only trong xgboost 2.0.3 nên
  KHÔNG được gán.
- `pipeline.py` **không** được dùng `from __future__ import annotations` (KFP nội soi object
  annotation thật).
- Tag `:0.1.0` (không phải `:latest`) giữ `imagePullPolicy=IfNotPresent`, nên run pod dùng image đã
  kind-load.

## Data versioning — Delta snapshot tăng dần

Mỗi run version dữ liệu training để truy vết dữ liệu đã dùng. Copy toàn
bộ snapshot feature mỗi run sẽ làm storage tăng tuyến tính; thay vào đó `version_training_pull` ghi
một **delta tăng dần**.

**Cơ chế.** Component đọc chính Parquet mà `load_features` tạo, tag mỗi dòng bằng một `snapshot_id`
(pull này) + `pulled_at`, rồi MERGE-upsert vào một Delta Lake table trên MinIO key theo `customer_id`:

- **Run đầu** tạo bảng (`s3://lakehouse/ml/training_snapshots`).
- **Run sau** MERGE: dòng có feature/label thay đổi được cập nhật, customer mới được chèn, và **dòng
  không đổi được carry-forward, không copy lại**. Một commit vì vậy chỉ lưu delta.
- Delta **time travel** (`DeltaTable(uri, version=k)`) xem lại trạng thái bảng sau run *k*. MERGE không xóa khách
  vắng mặt trong pull mới, nên một version có thể chứa khách ngoài mẫu của run đó.

Transaction log của Delta ghi `operationMetrics` mỗi commit (`num_target_rows_inserted` +
`num_target_rows_updated` = delta thực ghi, vs `num_target_rows_copied` = carry-forward). Component
log các số này và phát ra dưới dạng KFP metric.

Credential MinIO được inject từ k8s Secret **`minio-credentials`** qua
`kfp.kubernetes.use_secret_as_env` — không bao giờ inline.

Log của step cho thấy mỗi pull chỉ ghi phần delta (`op=MERGE`, `rows_written_delta` ≪ tổng dòng):

![Log step version-training-pull: MERGE Delta chỉ ghi phần delta](./images/data_versioning_log.png)

Trên MinIO, bảng có `_delta_log/` với nhiều commit `.json` — mỗi run một version:

![Bucket lakehouse/ml/training_snapshots với _delta_log nhiều version commit](./images/data_versioning_minio.png)

### Kiểm tra time travel

Sau hai run trở lên, xem history đã version:

```bash
kubectl port-forward -n data-platform svc/minio 9000:9000 &
uv run --with "deltalake==0.24.0" --with pandas --with pyarrow python - <<'PY'
import os
from deltalake import DeltaTable
storage = {
    "AWS_ENDPOINT_URL": "http://localhost:9000",
    "AWS_ACCESS_KEY_ID": os.environ["MINIO_ACCESS_KEY"],
    "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_SECRET_KEY"],
    "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true",
}
uri = "s3://lakehouse/ml/training_snapshots"
dt = DeltaTable(uri, storage_options=storage)
for h in dt.history():                       # mới nhất trước
    print(h["version"], h["operation"], h.get("operationMetrics", {}))
print("latest rows:", dt.to_pandas().shape[0])
print("run-0 rows :", DeltaTable(uri, version=0, storage_options=storage).to_pandas().shape[0])
PY
```

Metric của commit mới nhất cho thấy `num_target_rows_inserted + num_target_rows_updated` nhỏ hơn
nhiều `num_target_rows_copied` — chính là phần storage tiết kiệm được của delta tăng dần.

---

[← Danh mục tài liệu](README.md)
