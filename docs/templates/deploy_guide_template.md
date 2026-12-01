# Triển khai <Tên component>

> Tài liệu này phải giúp một người tự deploy lại component từ đầu.
> Viết bằng tiếng Việt, giữ nguyên các thuật ngữ kỹ thuật (pod, helm, namespace, ingress, ...).
> Trình bày **từng bước thủ công** — mỗi lệnh helm/kubectl/terraform đều được giải thích ý nghĩa,
> KHÔNG viết kiểu "chạy `install.sh`".

## Mục đích

Component này làm gì trong nền tảng fraud detection, nó khớp vào đâu trong kiến trúc tổng thể, và
vì sao nền tảng cần nó.

## Điều kiện tiên quyết (Prerequisites)

- Cluster Kind đang chạy (`kind get clusters` → kết quả mong đợi).
- Namespace: `<namespace>`.
- Các dependency phải deploy trước (ví dụ: Kafka trước khi chạy Flink jobs).
- Công cụ + phiên bản cần có: `kubectl`, `helm`, `terraform`, ...
- Secret cần thiết (tên + nơi lưu — Vault path / Jenkins credential id / tên k8s secret;
  TUYỆT ĐỐI không ghi giá trị secret).

## Cấu hình (Configuration)

- Helm chart + phiên bản (hoặc đường dẫn manifest).
- Các giá trị `values` được override (dán đúng đoạn `values.yaml` hoặc cờ `--set`).
- Resource requests/limits đã chọn và lý do (Kind bị giới hạn tài nguyên).

## Các bước triển khai

Giải thích và chạy tuần tự từng bước:

**Bước 1 — Tạo namespace.** Tách riêng component vào namespace của nó:
```bash
kubectl create namespace <namespace>
```

**Bước 2 — Thêm helm repo (nếu dùng helm).** Trỏ tới repo chứa chart:
```bash
helm repo add <repo> <url>
helm repo update <repo>
```

**Bước 3 — Cài đặt.** `--version` ghim phiên bản để tái lập; `-f values.yaml` nạp cấu hình;
`--wait` chờ pod sẵn sàng:
```bash
helm upgrade --install <release> <repo>/<chart> \
  --namespace <namespace> --version <x.y.z> \
  -f deploy/<component_name>/values.yaml --wait
```

## Kiểm tra (Verification)

Lệnh + kết quả mong đợi chứng minh deploy thành công:
```bash
kubectl get pods -n <namespace>
# Mong đợi: <pod-name> 1/1 Running
```

## Rollback / Gỡ cài đặt

```bash
helm rollback <release> <revision> -n <namespace>
helm uninstall <release> -n <namespace>
```

## Xử lý sự cố (Troubleshooting)

Các lỗi từng gặp và cách khắc phục (ví dụ: clock skew sau khi reboot dual-boot → kiểm tra giờ node;
giới hạn pull image trên Kind → nạp trước bằng `kind load docker-image`).
