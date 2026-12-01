# Triển khai cert-manager (prerequisite của KServe)

cert-manager cấp và xoay vòng các TLS certificate mà các validating/mutating admission webhook
của KServe cần. Nó phải được cài và Ready **trước** KServe.

## Mục đích

Cung cấp quản lý certificate trong cluster (CRD `Certificate`/`Issuer` + webhook) để các webhook
của KServe controller khởi động với serving cert hợp lệ.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy.
- `kubectl` context = `kind-fraud-detection`.
- Mạng outbound tới `github.com` (manifest) + `quay.io` (image).

## Các bước triển khai

Đặt biến version (ghim để tái lập):
```bash
CERT_MANAGER_VERSION="v1.15.3"
MANIFEST="https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml"
```

**Bước 1 — Apply manifest upstream đã ghim.** Manifest này tạo namespace `cert-manager`, các CRD,
controller, webhook và cainjector:
```bash
kubectl apply -f "$MANIFEST"
```

**Bước 2 — Chờ cả ba Deployment Available.** cert-manager gồm 3 Deployment; chờ từng cái rollout
xong:
```bash
for deploy in cert-manager cert-manager-webhook cert-manager-cainjector; do
  kubectl -n cert-manager rollout status "deploy/${deploy}" --timeout=180s
done
```

## Kiểm tra

```bash
kubectl get pods -n cert-manager
# mong đợi: cert-manager, cert-manager-webhook, cert-manager-cainjector đều 1/1 Running
kubectl get crd | grep cert-manager.io
```

## Gỡ cài đặt và rollback

```bash
kubectl delete -f https://github.com/cert-manager/cert-manager/releases/download/v1.15.3/cert-manager.yaml
```

## Xử lý sự cố

- **Pod webhook không Ready**: webhook cần tự bootstrap self-signed cert của nó; cho nó tới ~60s.
  Nếu vẫn `ContainerCreating`, kiểm tra việc pull image từ `quay.io`.
- **Lỗi webhook của KServe ngay sau khi cài**: cert-manager chưa Ready — chờ cả ba Deployment
  trước khi cài KServe.

---

[← Danh mục tài liệu](../README.md)
