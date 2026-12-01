# Triển khai Kafka (Strimzi)

Deploy một cluster Apache Kafka single-node (chế độ KRaft) qua Strimzi operator lên cluster Kind
cục bộ — xương sống streaming cho các Flink job.

## Mục đích

Kafka là transport streaming giữa **streaming generator** giao dịch và các job xử lý **Flink**:

```
streaming_generator --(KafkaSink)--> transactions_stream --(Flink)--> transaction_features
```

- `transactions_stream` — sự kiện giao dịch thô (JSON), key theo `customer_id`.
- `transaction_features` — feature windowed theo customer do Flink phát ra; là input mà feature
  store materialize từ đó.

Kafka là một deployable unit (một broker) theo luật của sơ đồ kiến trúc.

## Điều kiện tiên quyết

- Cluster Kind đang chạy: `kind get clusters` → `fraud-detection`.
- Namespace: `kafka` (tạo bên dưới).
- Công cụ: `kubectl`, `helm`.
- Helm repo:
  ```bash
  helm repo add strimzi https://strimzi.io/charts/
  helm repo update strimzi
  ```

## Cấu hình

- **Operator:** chart `strimzi/strimzi-kafka-operator` **1.1.0** (image operator
  `quay.io/strimzi/operator:1.1.0`). Values: `deploy/kafka/operator_values.yaml` — cài vào `kafka`,
  chỉ watch namespace đó (`watchAnyNamespace: false`), resource vừa phải.
- **Kafka cluster:** `deploy/kafka/kafka_cluster.yaml` — API version **`kafka.strimzi.io/v1`**
  (Strimzi 1.1.0 nâng CRD từ `v1beta2` lên).
  - **KRaft, single node.** Kafka 4.x bỏ ZooKeeper, nên cluster là một `KafkaNodePool` (`dual-role`:
    `controller` + `broker`, 1 replica) cộng một resource `Kafka` annotate
    `strimzi.io/node-pools: enabled` và `strimzi.io/kraft: enabled`.
  - Kafka **version 4.2.0**, `metadataVersion: 4.2-IV1` (phải khớp version — xem Xử lý sự cố).
  - Listener PLAINTEXT nội bộ trên `9092` (không TLS/external listener — mọi client chạy trong
    cluster).
  - Mọi replication factor `1` (single broker); storage `persistent-claim` 3Gi.
  - `entityOperator` với `topicOperator` + `userOperator` để resource `KafkaTopic` được reconcile.
- **Topics:** `deploy/kafka/topics.yaml` — `transactions_stream` và `transaction_features`, mỗi cái
  3 partition / 1 replica, retention 1 ngày. Tên metadata của `KafkaTopic` phải là DNS label (dùng
  gạch nối), nên tên topic Kafka thật được đặt tường minh qua `spec.topicName` (dùng gạch dưới, khớp
  config generator/Flink).
- **Địa chỉ bootstrap in-cluster:** `fraud-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092`.

## Các bước triển khai

```bash
cd /home/anjuly/Desktop/fraud_detection
```

**Bước 1 — Cài Strimzi operator.** Tạo namespace rồi cài chart đã ghim version, `--wait` để chờ
operator sẵn sàng:
```bash
kubectl create namespace kafka
helm install strimzi-operator strimzi/strimzi-kafka-operator \
  --version 1.1.0 -n kafka \
  -f deploy/kafka/operator_values.yaml \
  --wait --timeout 5m
```

**Bước 2 — Tạo Kafka cluster** (KRaft single node) và chờ đến khi Ready:
```bash
kubectl apply -f deploy/kafka/kafka_cluster.yaml
kubectl wait kafka/fraud-kafka -n kafka --for=condition=Ready --timeout=5m
```

**Bước 3 — Tạo các topic:**
```bash
kubectl apply -f deploy/kafka/topics.yaml
```

## Kiểm tra

```bash
kubectl get pods -n kafka
# Mong đợi:
#   strimzi-cluster-operator-...     1/1   Running
#   fraud-kafka-dual-role-0          1/1   Running
#   fraud-kafka-entity-operator-...  2/2   Running

kubectl get kafka fraud-kafka -n kafka           # READY: True
kubectl get kafkatopic -n kafka                  # cả 2 topic READY True

# Liệt kê topic từ trong broker.
kubectl exec -n kafka fraud-kafka-dual-role-0 -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
# Mong đợi: transactions_stream, transaction_features (+ __consumer_offsets nội bộ)
```

## Gỡ cài đặt và rollback

```bash
# Xóa topic và cluster trước (finalizer của operator), rồi mới xóa operator.
kubectl delete -f deploy/kafka/topics.yaml
kubectl delete -f deploy/kafka/kafka_cluster.yaml
helm uninstall strimzi-operator -n kafka
kubectl delete pvc --all -n kafka        # wipe dữ liệu broker
kubectl delete namespace kafka
```

## Xử lý sự cố

- **`no matches for kind "Kafka" in version kafka.strimzi.io/v1beta2`.** Strimzi 1.1.0 phục vụ CRD
  ở **`v1`**, không phải `v1beta2`. Kiểm tra bằng
  `kubectl get crd kafkas.kafka.strimzi.io -o jsonpath='{.spec.versions[*].name}'` và đặt
  `apiVersion: kafka.strimzi.io/v1` trong manifest.
- **`Metadata version 4.2-IV3 is invalid` (Kafka NotReady, không có broker pod).** `metadataVersion`
  phải là một giá trị operator hỗ trợ cho Kafka version đã chọn. Với Kafka 4.2.0 dùng `4.2-IV1`.
  Log operator liệt kê mọi giá trị hỗ trợ (`kubectl logs deploy/strimzi-cluster-operator -n kafka`).
- **Broker pod kẹt `Pending`.** Thường do PVC `persistent-claim` không bind được — kiểm tra
  `kubectl get pvc -n kafka` và provisioner `local-path`.
- **Client không resolve được broker.** Dùng bootstrap in-cluster
  `fraud-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092`; advertised listener theo từng broker
  chỉ nội bộ (không cấu hình external listener).
- **Pod hoạt động sai sau khi reboot host (RTC skew dual-boot).** Kiểm tra đồng bộ giờ node và
  restart `kube-proxy` nếu VIP của Service trả "connection refused".

---

[← Danh mục tài liệu](../README.md)
