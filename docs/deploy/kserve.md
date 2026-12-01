# Triển khai KServe (RawDeployment trên Kind)

KServe là nền tảng inference model. Nó được cài ở chế độ **RawDeployment** để một
`InferenceService` render thành một Deployment + Service Kubernetes thuần (+ HPA tùy chọn), chỉ cần
cert-manager — **không Knative/Istio** (setup nhẹ, best-practice cho Kind). Bản thân model fraud
được phục vụ trong [`inference_kserve.md`](inference_kserve.md).

## Mục đích

Cài các CRD + controller của KServe và các ServingRuntime có sẵn của nó (gồm `kserve-xgbserver`) để
model đã đăng ký được phục vụ khai báo qua KServe SDK.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection`.
- **cert-manager đã cài + Ready** ([`cert_manager.md`](cert_manager.md)).
- Helm 3, Docker, `kind` CLI.
- Mạng outbound tới `ghcr.io` (charts + images) và `quay.io` (rbac-proxy).

## Các bước triển khai

Đặt biến chung:
```bash
CLUSTER=fraud-detection
KSERVE_VERSION=v0.13.0
NS=kserve
RBAC_PROXY_IMAGE=quay.io/brancz/kube-rbac-proxy:v0.13.1
```

**Bước 1 — Cài KServe CRD:**
```bash
helm upgrade --install kserve-crd "oci://ghcr.io/kserve/charts/kserve-crd" \
  --version "$KSERVE_VERSION" --namespace "$NS" --create-namespace --wait
```

**Bước 2 — Preload kube-rbac-proxy thay thế vào Kind (fix gcr sunset).** Controller KServe `v0.13.0`
ship một **sidecar** kube-rbac-proxy có image `gcr.io/kubebuilder/kube-rbac-proxy:v0.13.1` đã bị gỡ
khỏi gcr, nên pod treo ở `1/2 ImagePullBackOff`. Thay bằng image y hệt từ
`quay.io/brancz/kube-rbac-proxy:v0.13.1`:
```bash
docker pull "$RBAC_PROXY_IMAGE"
kind load docker-image "$RBAC_PROXY_IMAGE" --name "$CLUSTER"
```

**Bước 3 — Cài controller KServe ở RawDeployment mode.** Dùng `|| true` và KHÔNG `--wait` vì
controller sẽ ImagePullBackOff trên sidecar gcr chết cho tới khi patch ở bước sau:
```bash
helm upgrade --install kserve "oci://ghcr.io/kserve/charts/kserve" \
  --version "$KSERVE_VERSION" --namespace "$NS" \
  --set kserve.controller.deploymentMode=RawDeployment \
  --timeout 5m || true
```

**Bước 4 — Patch sidecar kube-rbac-proxy của controller:**
```bash
kubectl -n "$NS" set image deployment/kserve-controller-manager \
  kube-rbac-proxy="$RBAC_PROXY_IMAGE"
kubectl -n "$NS" rollout status deployment/kserve-controller-manager --timeout=180s
```

**Bước 5 — Chờ serving cert của webhook, rồi (re-)apply các ServingRuntime.** Ở lần helm install đầu
tiên, các ClusterServingRuntime fail vì webhook cert chưa được cấp. Giờ cert-manager đã cấp
serving-cert (và cainjector đã inject caBundle), chạy lại upgrade để tạo chúng. Lệnh apply báo một
SERVER-SIDE-APPLY CONFLICT trên hai field ta cố ý sở hữu ở chỗ khác (image kube-rbac-proxy qua
kubectl-set, caBundle qua cert-manager-cainjector); điều đó **vô hại** — ServingRuntime vẫn được
tạo:
```bash
kubectl -n "$NS" wait --for=condition=Ready certificate/serving-cert --timeout=120s
helm upgrade --install kserve "oci://ghcr.io/kserve/charts/kserve" \
  --version "$KSERVE_VERSION" --namespace "$NS" \
  --set kserve.controller.deploymentMode=RawDeployment \
  --timeout 5m || echo "  (SSA conflict vô hại trên image rbac-proxy / caBundle — xem ghi chú trên)"
```

**Bước 6 — Xác minh ClusterServingRuntime xgboost đã đăng ký:**
```bash
kubectl get clusterservingruntimes.serving.kserve.io kserve-xgbserver \
  || echo "WARN: runtime kserve-xgbserver thiếu — chạy lại một khi controller Ready."
```

## Các thiết lập chính

| Thiết lập | Value | Vì sao |
|-----------|-------|--------|
| `kserve.controller.deploymentMode` | `RawDeployment` | Deployment+Service, không Knative/Istio trên Kind. |
| KServe version | `v0.13.0` | Đã kiểm chạy được trên cluster này. |
| image rbac-proxy | `quay.io/brancz/kube-rbac-proxy:v0.13.1` | Thay thế gcr.io sunset. |

## Kiểm tra

```bash
kubectl get pods -n kserve
# mong đợi: kserve-controller-manager 2/2 Running
kubectl get clusterservingruntimes
# mong đợi: kserve-xgbserver (cùng nhiều cái khác)
```

## Gỡ cài đặt và rollback

```bash
helm uninstall kserve -n kserve
helm uninstall kserve-crd -n kserve
```

## Xử lý sự cố

- **Controller kẹt `1/2 ImagePullBackOff`**: patch rbac-proxy chưa apply — chạy lại Bước 4
  (`kubectl set image ... kube-rbac-proxy=quay.io/brancz/kube-rbac-proxy:v0.13.1`).
- **Runtime `kserve-xgbserver` thiếu**: cài ClusterServingRuntime chạy đua với webhook cert. Chạy
  lại `helm upgrade --install kserve ...` một khi controller Ready (Bước 5 làm điều này sau khi chờ
  `certificate/serving-cert`).
- **helm báo `conflict` server-side-apply** trên `.spec...containers["kube-rbac-proxy"].image` và
  `...clientConfig.caBundle`: đây là **vô hại**. Các field đó do patch `kubectl set image` của ta và
  cert-manager-cainjector sở hữu; ServingRuntime vẫn được tạo. Xác minh bằng
  `kubectl get clusterservingruntimes` (mong đợi `kserve-xgbserver`).
- **Webhook `x509`/`connection refused` khi apply**: cert-manager chưa Ready trước KServe — xác
  minh `kubectl get pods -n cert-manager` rồi cài lại KServe.
- **`connection refused` tới Service sau khi reboot host**: kube-proxy stale — restart kube-proxy
  trên mọi node.

---

[← Danh mục tài liệu](../README.md)
