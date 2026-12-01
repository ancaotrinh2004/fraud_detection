# Triển khai Kafka UI

Deploy web console Provectus Kafka UI để duyệt topic và message trên cluster Strimzi
`fraud-kafka`.

## Mục đích

Một web console dễ đọc để duyệt các topic streaming, xem message (giao dịch thô và feature
windowed của Flink), key, partition, offset và consumer-group lag — thay thế dễ chịu hơn cho
`kafka-console-consumer` khi kiểm tra dữ liệu.

```
Kafka UI  --->  fraud-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092
```

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy.
- Kafka (Strimzi) đã deploy và Ready — xem [kafka_strimzi.md](kafka_strimzi.md).
- Namespace `kafka` (đã được tạo khi cài Kafka).
- Image `provectuslabs/kafka-ui:latest` có sẵn cục bộ và đã load vào Kind (bước bên dưới). Công
  cụ: `docker`, `kind`, `kubectl`.

## Cấu hình

- **Manifest:** `deploy/kafka/kafka_ui.yaml` — một `Deployment` (1 replica) + một `Service`
  `ClusterIP` trên port `8080`, trong namespace `kafka`.
- **Đấu nối cluster (env):**
  - `KAFKA_CLUSTERS_0_NAME = fraud-kafka`
  - `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS = fraud-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092`
  - `DYNAMIC_CONFIG_ENABLED = true`
- **Truy cập:** chỉ `ClusterIP` (không Ingress) — vào qua `kubectl port-forward`. Không auth
  (console single-tenant cục bộ).
- **Health:** readiness probe trên `/actuator/health` (port 8080).

## Các bước triển khai

```bash
cd /home/anjuly/Desktop/fraud_detection
```

**Bước 1 — Load image vào Kind** (pullPolicy là IfNotPresent):
```bash
kind load docker-image provectuslabs/kafka-ui:latest --name fraud-detection
```

**Bước 2 — Deploy và chờ đến khi Ready:**
```bash
kubectl apply -f deploy/kafka/kafka_ui.yaml
kubectl wait --for=condition=available deploy/kafka-ui -n kafka --timeout=3m
```

## Kiểm tra

```bash
kubectl get pods,svc -n kafka -l app=kafka-ui
# Mong đợi: pod/kafka-ui-... 1/1 Running ; service/kafka-ui ClusterIP :8080

# Mở console.
kubectl port-forward svc/kafka-ui 8090:8080 -n kafka
# Duyệt http://localhost:8090

# Smoke test API (từ host, với port-forward đang chạy):
curl -s localhost:8090/actuator/health                          # {"status":"UP",...}
curl -s localhost:8090/api/clusters/fraud-kafka/topics | python3 \
  -c "import sys,json;print([t['name'] for t in json.load(sys.stdin)])"
# Mong đợi: ['transaction_features', 'transactions_stream']
```

Trong UI: **Topics → transactions_stream** (event thô) và **transaction_features** (output Flink)
→ mở một topic → tab **Messages** để đọc payload JSON, key, partition và offset.

![kafka_ui](../images/kafka_ui.png)
![transaction_features](../images/transaction_feature.png)

![transaction stream](../images/transaction_stream.png)

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/kafka/kafka_ui.yaml
```

## Xử lý sự cố

- **UI load được nhưng không thấy cluster / "offline".** Kiểm tra
  `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS` resolve đúng bootstrap in-cluster
  (`fraud-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092`) và cluster Kafka đang Ready
  (`kubectl get kafka fraud-kafka -n kafka`).
- **`curl` trong pod không trả gì.** Image không ship `curl`; readiness probe dùng HTTP GET của
  chính kubelet. Thay vào đó xác minh qua `port-forward` + `curl` phía host.
- **ImagePullBackOff.** Image được load vào Kind theo tên với `imagePullPolicy: IfNotPresent`;
  chạy lại bước `kind load` nếu node bị tạo lại.

---

[← Danh mục tài liệu](../README.md)
