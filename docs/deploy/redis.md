# Triển khai Redis (Feast Online Store)

Deploy một Redis single-node lên cluster Kind cục bộ làm **Feast online store**.
Feature đã materialize được phục vụ từ đây cho inference độ trễ thấp.

## Mục đích

Feast chia feature thành một **offline store** (schema `gold` của PostgreSQL, cho training /
point-in-time retrieval) và một **online store** (Redis, cho serving nhanh). Redis này giữ giá trị
feature mới nhất đã materialize theo từng entity. Xem [feature_store.md](../feature_store.md) cho
Feast repo và luồng materialize.

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy.
- Có `kubectl`. Namespace `ml-serving` được manifest tạo.

## Cấu hình

- Manifest: `deploy/redis/redis.yaml` — Namespace `ml-serving`, một Deployment `redis`
  (`redis:7.4-alpine`, 1 replica, `--appendonly no`, resource nhỏ, readiness/liveness tcp trên
  6379) và một Service ClusterIP `redis` trên port 6379.
- Không auth (demo single-tenant cục bộ). Với deploy thật, đặt password qua một k8s Secret và tham
  chiếu nó từ cả Redis lẫn Feast `online_store.connection_string`.

## Các bước triển khai

**Bước 1 — Apply manifest** (tạo namespace + Deployment + Service):
```bash
cd /home/anjuly/Desktop/fraud_detection
kubectl apply -f deploy/redis/redis.yaml
```

**Bước 2 — Chờ sẵn sàng:**
```bash
kubectl rollout status deploy/redis -n ml-serving --timeout=90s
```

## Kiểm tra

```bash
kubectl get pods -n ml-serving
# Mong đợi:
#   redis-xxxxxxxxxx-xxxxx   1/1   Running

# PING server từ trong pod.
kubectl exec -n ml-serving deploy/redis -- redis-cli ping        # -> PONG

# Sau khi Feast materialize, key xuất hiện (prefix theo tên project):
kubectl exec -n ml-serving deploy/redis -- redis-cli dbsize
```

## Truy cập từ host (cho các lần chạy Feast cục bộ)

Feast chạy cục bộ qua `uv`, nên port-forward Redis ra host khi apply / materialize:

```bash
kubectl port-forward -n ml-serving svc/redis 6379:6379
# Feast dùng FEAST_REDIS_CONNECTION=localhost:6379
```

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/redis/redis.yaml
# (Tuỳ chọn) xóa namespace nếu không còn gì dùng:
kubectl delete namespace ml-serving
```

## Xử lý sự cố

- **Feast báo `redis.exceptions.ConnectionError` khi materialize.** Port-forward không chạy hoặc
  đã chết (pod restart). Chạy lại `kubectl port-forward -n ml-serving svc/redis 6379:6379`.
- **Pod không Ready.** Kiểm tra `kubectl logs deploy/redis -n ml-serving`; probe tcp cần port 6379
  mở.
- **Mất dữ liệu sau khi pod restart.** Đúng như thiết kế — Redis này dùng `--appendonly no` và là
  một online cache ephemeral; chạy lại `feast materialize` để nạp lại.

---

[← Danh mục tài liệu](../README.md)
