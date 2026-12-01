# Triển khai Kubeflow Pipelines (KFP) Standalone

Hướng dẫn triển khai KFP từ đầu trên cluster Kind.

## Mục đích

Kubeflow Pipelines là **orchestrator training-pipeline ML**. Một pipeline đã compile (load features
→ split → train distributed XGBoost → register to
MLflow) được upload lên KFP và chạy như một Argo Workflow; mỗi step là một container, và
artifact/metadata được backend KFP theo dõi. Model đã train được đăng ký vào MLflow (xem
[`mlflow.md`](mlflow.md)).

Guide này deploy **KFP standalone v2.2.0** (không platform Kubeflow đầy đủ / không Istio) vào
namespace hard-code `kubeflow` — dấu chân nhẹ nhất mà vẫn có UI pipelines + backend + Argo executor.

## Điều kiện tiên quyết

- Cluster Kind đang chạy:
  ```bash
  kind get clusters      # → fraud-detection
  ```
- Công cụ: `docker`, `kind`, `kubectl` (v1.35+, có kustomize built-in), `jq`.
- Mạng outbound tới `github.com` (kustomize base từ xa), Docker Hub, `quay.io`.
- **Postgres nền tảng** trong `data-platform` với secret `postgres-credentials` (copy vào `kubeflow`
  ở Bước 6 để SQL loader của một run đọc được warehouse `gold`). Xem [`postgres.md`](postgres.md).
- **MLflow** trong `ml-serving` nếu bước cuối của pipeline đăng ký model (truy cập in-cluster tại
  `http://mlflow.ml-serving.svc.cluster.local:5000`).
- **RAM**: KFP là ~15 pod. Trên laptop 22Gi này, scale down các component tùy chọn nặng trước (ví dụ
  DataHub — xem [`datahub.md`](datahub.md)) để giữ headroom.

## Cấu hình — vấn đề gcr.io sunset

Đến 2026 Google đã ngừng `gcr.io`, và **sáu** image mà manifest upstream KFP 2.2.0 tham chiếu đã
biến mất. Các bước bên dưới thay từng cái và `kind load` nó. Đây chính là lý do một lệnh
`kubectl apply -k` trơn **không** chạy được:

| Component | Image gcr.io chết | Thay thế |
|-----------|-------------------|----------|
| `ml-pipeline-ui` (frontend) | `gcr.io/ml-pipeline/frontend:*` | `docker.io/charmedkubeflow/frontend:2.3.0-111c139` |
| `minio` | `gcr.io/ml-pipeline/minio:…-license-compliance` | `docker.io/minio/minio:RELEASE.2019-08-14T20-37-41Z` |
| KFP driver (run-time) | `gcr.io/ml-pipeline/kfp-driver@sha256:…` | `docker.io/charmedkubeflow/kfp-driver:2.2.0-784baed` |
| KFP launcher (run-time) | `gcr.io/ml-pipeline/kfp-launcher@sha256:…` | `docker.io/charmedkubeflow/kfp-launcher:2.2.0-e5ad32c` |
| Argo executor (run-time) | `gcr.io/ml-pipeline/argoexec:v3.4.16-license-compliance` | `quay.io/argoproj/argoexec:v3.4.16` |

Các điều chỉnh thêm cho frontend (image charmed là một "rock", entrypoint `pebble enter`, không phải
node) — đều trong `deploy/kubeflow/frontend_patch.yaml`:

- `command: ["node","/server/dist/server.js","/client/","3000"]` — entrypoint thật đọc từ pebble
  layer của rock.
- Probe `/health` chuyển từ `exec[wget]` (rock không có `wget`) sang `httpGet
  /apis/v1beta1/healthz:3000`.
- `DISABLE_GKE_METADATA=true` — nếu không, browser gọi `/system/project-id` khiến server fetch
  `http://metadata/…` (GKE metadata), mà off-GCP là một unhandled rejection **crash-loop** UI ("failed
  to retrieve list of pipelines" trong browser dù backend healthy). Với cờ này nó trả HTTP 500 vô
  hại thay vào đó.

Cách inject các thay thế run-time (chúng digest-pinned upstream nên không retag đơn giản được):

- driver/launcher → env apiserver `V2_DRIVER_IMAGE` / `V2_LAUNCHER_IMAGE`.
- argo executor → cờ container `workflow-controller` `--executor-image=<img>`.

## Các bước triển khai

Đặt biến chung:
```bash
cd /home/anjuly/Desktop/fraud_detection
KFP_VERSION=2.2.0
CLUSTER=fraud-detection
NS=kubeflow
HERE=deploy/kubeflow
FRONTEND_IMG="docker.io/charmedkubeflow/frontend:2.3.0-111c139"
MINIO_IMG="docker.io/minio/minio:RELEASE.2019-08-14T20-37-41Z"
DRIVER_IMG="docker.io/charmedkubeflow/kfp-driver:2.2.0-784baed"
LAUNCHER_IMG="docker.io/charmedkubeflow/kfp-launcher:2.2.0-e5ad32c"
ARGOEXEC_IMG="quay.io/argoproj/argoexec:v3.4.16"
```

**Bước 1 — Pre-pull + kind-load các image thay thế:**
```bash
for img in "$FRONTEND_IMG" "$MINIO_IMG" "$DRIVER_IMG" "$LAUNCHER_IMG" "$ARGOEXEC_IMG"; do
  docker pull "$img"
  kind load docker-image "$img" --name "$CLUSTER"
done
```

**Bước 2 — Apply cluster-scoped resources (CRD, RBAC).** Lần apply đầu thường fail một phần khi CRD
đang đăng ký — retry tới khi ăn:
```bash
for i in 1 2 3; do
  kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=${KFP_VERSION}" && break
  echo "  (retry $i: chờ CRD đăng ký)"; sleep 10
done
kubectl wait --for=condition=established --timeout=60s crd/applications.app.k8s.io 2>/dev/null || true
```

**Bước 3 — Apply platform-agnostic env** (backend KFP + UI + minio + mysql), retry vì webhook/CRD
chưa sẵn sàng:
```bash
for i in 1 2 3 4 5; do
  kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/env/platform-agnostic?ref=${KFP_VERSION}" && break
  echo "  (retry $i: webhook/CRD chưa sẵn sàng)"; sleep 15
done
```

**Bước 4 — Thay image UI + storage (gcr.io sunset):**
```bash
# Frontend: image + override command node + probe httpGet + DISABLE_GKE_METADATA.
kubectl patch deployment ml-pipeline-ui -n "$NS" \
  --type strategic --patch-file "${HERE}/frontend_patch.yaml"
# MinIO: mirror gcr đã bị purge bọc đúng stock release này.
kubectl set image deployment/minio -n "$NS" minio="$MINIO_IMG"
```

**Bước 5 — Thay image RUN-time (driver / launcher / argo executor).** Driver + launcher được
apiserver inject vào run pod qua env override (image digest-pinned upstream không retag được). Argo
workflow executor image được set qua cờ `--executor-image` của container `workflow-controller`; viết
lại danh sách args một cách idempotent bằng `jq` (bỏ cờ `--executor-image` cũ, rồi append của ta):
```bash
kubectl set env deployment/ml-pipeline -n "$NS" \
  V2_DRIVER_IMAGE="$DRIVER_IMG" V2_LAUNCHER_IMAGE="$LAUNCHER_IMG"

WC_ARGS=$(kubectl get deployment workflow-controller -n "$NS" \
  -o jsonpath='{.spec.template.spec.containers[0].args}')
NEW_ARGS=$(printf '%s' "$WC_ARGS" | jq -c \
  --arg img "--executor-image=${ARGOEXEC_IMG}" '
    reduce .[] as $a ({out: [], skip: false};
      if .skip then {out: .out, skip: false}
      elif $a == "--executor-image" then {out: .out, skip: true}
      elif ($a | startswith("--executor-image=")) then {out: .out, skip: false}
      else {out: (.out + [$a]), skip: false} end)
    | .out + [$img]')
kubectl patch deployment workflow-controller -n "$NS" --type json -p \
  "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/args\",\"value\":${NEW_ARGS}}]"
```

**Bước 6 — Copy credential nền tảng vào namespace kubeflow.** Secret có phạm vi namespace; run pod
cần chúng cục bộ. Copy từ `data-platform` → `kubeflow` (`postgres-credentials` cho SQL feature
loader; `minio-credentials` cho Delta data-versioning writer):
```bash
for SECRET in postgres-credentials minio-credentials; do
  kubectl get secret "$SECRET" -n data-platform -o yaml \
    | sed 's/namespace: data-platform/namespace: kubeflow/' \
    | grep -v -E '^\s*(resourceVersion|uid|creationTimestamp|selfLink):' \
    | kubectl apply -n "$NS" -f -
done
```

## Kiểm tra

```bash
kubectl get pods -n kubeflow
# Mong đợi: 14 pod, đều 1/1 Running
# (metadata-grpc / metadata-writer có thể restart vài lần lúc đầu khi chờ mysql
#  — bình thường và tự lành.)
```

Kiểm tra chức năng qua UI service:

```bash
# Cổng UI (8080 thường bị Airflow port-forward chiếm) → dùng 8095.
kubectl port-forward -n kubeflow svc/ml-pipeline-ui 8095:80

# Ở shell khác:
curl -s http://localhost:8095/apis/v1beta1/healthz
# JSON mong đợi: "apiServerReady":true, frontendTagName 2.3.0, apiServerTagName 2.2.0

curl -s "http://localhost:8095/apis/v2beta1/pipelines?page_size=5"
# Mong đợi: danh sách pipeline [Tutorial] đi kèm (backend truy cập được)

curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8095/system/project-id
# Mong đợi: 500 (vô hại) VÀ pod ml-pipeline-ui phải vẫn Running (chứng minh
# DISABLE_GKE_METADATA ngăn crash-loop).
```

Mở UI trong browser: `http://localhost:8095`.

## Chạy một pipeline (tham khảo)

Compile với SDK đã ghim (`kfp==2.7.0` + `kfp-kubernetes==1.2.0`; kfp-kubernetes mới hơn phát ra
field `SecretAsEnv.optional` mà driver 2.2.0 từ chối), rồi upload:

```python
import kfp
c = kfp.Client(host="http://localhost:8095")
c.upload_pipeline("ml/training_pipeline/pipeline.yaml", pipeline_name="fraud-training")
```

Ghi chú cho người viết pipeline:
- Endpoint in-cluster: Postgres `postgres.data-platform.svc.cluster.local:5432` (secret
  `postgres-credentials`, schema `gold`); MLflow `http://mlflow.ml-serving.svc.cluster.local:5000`.
- Inject warehouse creds vào một step bằng `kfp.kubernetes.use_secret_as_env(...)` với `secret_name`
  **tĩnh** (`postgres-credentials`), không phải pipeline parameter.
- Module pipeline **không** được dùng `from __future__ import annotations` — KFP nội soi các object
  annotation thật.

## Gỡ cài đặt và rollback

```bash
# Giải phóng RAM nhưng giữ state (pipeline đã upload + lịch sử run):
bash deploy/kubeflow/teardown.sh --scale-only
# Khôi phục: kubectl scale deploy,statefulset --all -n kubeflow --replicas=1

# Gỡ hoàn toàn (PHÁ HỦY — xóa PVC MinIO/MySQL của KFP, tức mọi pipeline/run):
bash deploy/kubeflow/teardown.sh
```

## Xử lý sự cố

- **`ml-pipeline-ui` CrashLoopBackOff, browser "failed to retrieve list of pipelines"** → fetch
  GKE-metadata. Xác nhận `DISABLE_GKE_METADATA=true` có trên deployment (frontend_patch.yaml).
- **Pod UI `ImagePullBackOff` trên `gcr.io/ml-pipeline/frontend`** → patch image chưa apply; chạy lại
  Bước 4 (`kubectl patch … --patch-file frontend_patch.yaml`).
- **Pod của một run `ImagePullBackOff` trên `kfp-driver` / `kfp-launcher` / `argoexec`** → thiếu thay
  thế run-time (Bước 5). Xác minh:
  ```bash
  kubectl get deploy ml-pipeline -n kubeflow -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="V2_DRIVER_IMAGE")].value}'
  kubectl get deploy workflow-controller -n kubeflow -o jsonpath='{.spec.template.spec.containers[0].args}'
  ```
- **`kubectl apply -k github.com/…` treo / một phần** → kustomize từ xa + CRD race; các bước đã có
  retry. Chạy lại an toàn (declarative).
- **Sau khi reboot host** pod restart ("Pod sandbox changed"); xác minh giờ node (RTC skew trên host
  dual-boot này) và nếu VIP của Service trả "connection refused", restart kube-proxy trên mọi node
  (xem [`kind.md`](kind.md)).

---

[← Danh mục tài liệu](../README.md)
