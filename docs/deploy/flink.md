# Triển khai Flink (Streaming Feature Job)

Deploy Apache Flink Kubernetes Operator và job feature windowed PyFlink lên cluster Kind cục bộ.

## Mục đích

Chạy `processing.flink_jobs.windowed_features` như một Flink **Application** trên một cặp JobManager
+ TaskManager do Flink Kubernetes Operator quản lý. Job consume giao dịch thô từ Kafka, khử trùng,
áp tumbling window theo event-time cho mỗi customer, và ghi feature windowed trở lại Kafka:

```
Kafka(transactions_stream) -> dedup -> event-time window -> Kafka(transaction_features)
```

Variant tối ưu (baseline / burst / late / dedup / full) được chọn bằng `FLINK_JOB_VARIANT`; xem
[flink_streaming.md](../flink_streaming.md) cho giải thích + code capture theo từng variant. Kafka
được deploy riêng — xem [kafka_strimzi.md](kafka_strimzi.md).

## Điều kiện tiên quyết

- Cluster Kind `fraud-detection` đang chạy.
- Kafka (Strimzi) đã deploy và các topic `transactions_stream` / `transaction_features` Ready — xem
  [kafka_strimzi.md](kafka_strimzi.md).
- Namespace `flink` (tạo bên dưới).
- Công cụ: `docker`, `kind`, `kubectl`, `helm`.
- Helm repo:
  ```bash
  helm repo add flink-operator-repo \
    https://downloads.apache.org/flink/flink-kubernetes-operator-1.12.1/
  helm repo update flink-operator-repo
  ```

## Cấu hình

- **Operator:** `flink-operator-repo/flink-kubernetes-operator` **1.12.1**. Values
  `deploy/flink/operator_values.yaml` đặt `webhook.create: false` để operator **không** cần
  cert-manager (bớt một component cục bộ), và `watchNamespaces: [flink]`.
- **Job image:** `fraud/flink-job:0.2.1`, build multi-stage từ `processing/flink_jobs/Dockerfile`
  (`FROM flink:1.20.5`). Nó ship JAR connector Kafka trên `/opt/flink/lib`, các dep PyFlink (build
  trong stage `builder`, không có compiler trong image cuối), và cả package `processing` lẫn
  `data_generator` (cái sau để cùng image chạy được producer). Kích thước image ≈ 1.53 GB.
- **FlinkDeployment:** `deploy/flink/flink_deployment.yaml` — Application mode, `flinkVersion:
  v1_20`, `serviceAccount: flink` (do operator chart tạo), 1 JobManager (0.5 cpu / 1Gi) + 1
  TaskManager (1 cpu / 1.5Gi, 3 slot), parallelism 3. Job chạy qua PyFlink `PythonDriver`
  (`-pym processing.flink_jobs.windowed_features`). Windowing tinh chỉnh cho demo được đặt qua env
  (`FLINK_WINDOW_SECONDS=30`, `FLINK_OUT_OF_ORDERNESS_SECONDS=15`,
  `FLINK_ALLOWED_LATENESS_SECONDS=60`) và variant qua `FLINK_JOB_VARIANT`. **Dùng một
  `KAFKA_GROUP_ID` duy nhất** để source đọc lại các event hiện có (xem Xử lý sự cố: committed offset
  override `earliest()`).
- **Producer:** `deploy/flink/producer_job.yaml` — một Job một-lần chạy `python -m data_generator
  streaming` với Kafka sink (`data_generator/configs/kafka_stream.yaml`) để publish ~20k event (kèm
  burst, 5% đến trễ, 2% duplicate) vào `transactions_stream`.

## Các bước triển khai

```bash
cd /home/anjuly/Desktop/fraud_detection
```

**Bước 1 — Build job image** (cũng dùng để chạy producer) và load vào Kind:
```bash
docker build -f processing/flink_jobs/Dockerfile -t fraud/flink-job:0.2.1 .
kind load docker-image fraud/flink-job:0.2.1 --name fraud-detection
```

**Bước 2 — Cài Flink Kubernetes Operator** (webhook tắt → không cần cert-manager):
```bash
kubectl create namespace flink
helm install flink-operator flink-operator-repo/flink-kubernetes-operator \
  --version 1.12.1 -n flink \
  -f deploy/flink/operator_values.yaml \
  --wait --timeout 5m
```

**Bước 3 — Deploy job feature streaming** và chờ job vào trạng thái RUNNING:
```bash
kubectl apply -f deploy/flink/flink_deployment.yaml
kubectl wait flinkdeployment/fraud-features-full -n flink \
  --for=jsonpath='{.status.jobStatus.state}'=RUNNING --timeout=5m
```

**Bước 4 — Publish stream giao dịch** để job có dữ liệu để window:
```bash
kubectl apply -f deploy/flink/producer_job.yaml
kubectl wait --for=condition=complete job/transactions-producer -n flink --timeout=5m
```

> Để chạy một variant tối ưu khác để so sánh, sửa `deploy/flink/flink_deployment.yaml`:
> đổi `metadata.name` (ví dụ `fraud-features-baseline`), `FLINK_JOB_VARIANT`, và `KAFKA_GROUP_ID`
> (một id mới), rồi `kubectl apply` và chạy lại producer. Chạy từng cái một — Kind nhỏ.

## Kiểm tra

```bash
kubectl get pods -n flink
# Mong đợi:
#   flink-kubernetes-operator-...          1/1   Running
#   fraud-features-full-...                1/1   Running   (JobManager)
#   fraud-features-full-taskmanager-1-...  1/1   Running   (TaskManager)

kubectl get flinkdeployment fraud-features-full -n flink \
  -o jsonpath='{.status.lifecycleState} {.status.jobStatus.state}{"\n"}'
# Mong đợi: STABLE RUNNING

# Feature windowed rơi vào topic output (đã ghi bền vững).
kubectl exec -n kafka fraud-kafka-dual-role-0 -- bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic transaction_features \
  --from-beginning --max-messages 5 --timeout-ms 15000
# Mong đợi: JSON theo customer với event_count / total_amount / avg_amount /
#           late_event_count trên window 30s.
```

Mở Flink UI (job graph, throughput, backpressure, checkpoint):

```bash
kubectl port-forward svc/fraud-features-full-rest 8081:8081 -n flink
# Duyệt http://localhost:8081
```

## Gỡ cài đặt và rollback

```bash
kubectl delete -f deploy/flink/producer_job.yaml --ignore-not-found
kubectl delete flinkdeployment fraud-features-full -n flink
helm uninstall flink-operator -n flink
kubectl delete namespace flink
```

## Xử lý sự cố

- **`ImportError: cannot import name 'UTC' from 'datetime'` (Python thoát code 1).** Image
  `flink:1.20.5` ship **Python 3.10**, nhưng `datetime.UTC` là 3.11+. Mọi code chạy trong image
  (`processing.flink_jobs`, `data_generator`) phải dùng `timezone.utc` (kèm `# noqa: UP017` để ruff
  target py311 không "nâng cấp" nó lại).
- **Job RUNNING nhưng source đọc 0 record / không có output.** Một consumer group có committed
  offset đã ở cuối topic sẽ override `OffsetsInitializer.earliest()` của source, nên nó bắt đầu ở
  cuối. Dùng một **`KAFKA_GROUP_ID` mới** (không có committed offset) để đọc lại event hiện có, hoặc
  đơn giản publish event mới bằng producer.
- **Source đọc mọi event nhưng window không bao giờ fire (`transaction_features` rỗng).** Window
  event-time chỉ fire khi watermark vượt qua window end. Một batch *bounded* để watermark đóng băng
  ở `maxEventTime - outOfOrderness`, nên window cuối không fire, và nếu `outOfOrderness` ≥ khoảng
  event-time của stream thì *không* window nào fire. Cách sửa: giữ `FLINK_OUT_OF_ORDERNESS_SECONDS`
  thấp hơn hẳn khoảng đó, và chạy lại producer — event mới (event-time ≈ hiện tại) đẩy watermark
  vượt qua window cũ và chúng fire.
- **Redeploy stateless vẫn resume offset cũ.** Sửa FlinkDeployment tại chỗ có thể khôi phục state
  offset của source từ checkpoint cuối. Để buộc reprocess sạch, `kubectl delete flinkdeployment ...`
  rồi apply lại (không checkpoint trước) — kết hợp với `KAFKA_GROUP_ID` mới.
- **Cài operator thất bại đòi cert-manager.** Webhook cần cert-manager; ta tắt nó bằng
  `webhook.create: false` trong `deploy/flink/operator_values.yaml`.
- **`Found 2 flink-python jar`.** Không copy một `flink-python*.jar` vào `/opt/flink/lib`;
  `jarURI` của FlinkDeployment đã trỏ tới `/opt/flink/opt/flink-python-1.20.5.jar` của base image.
- **Pod hoạt động sai sau khi reboot host (RTC skew dual-boot).** Kiểm tra đồng bộ giờ node và
  restart `kube-proxy` nếu VIP của Service trả "connection refused".

---

[← Danh mục tài liệu](../README.md)
