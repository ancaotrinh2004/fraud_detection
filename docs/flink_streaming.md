# Flink Streaming — Job Feature theo Window

Job Flink streaming biến luồng giao dịch thô thành các feature windowed theo từng customer, đồng
thời xử lý tường minh ba vấn đề chất lượng dữ liệu mà generator tiêm vào luồng — **burst**, **late
arrivals**, **duplicates** — và tính toán trên **window theo event-time**. Đây là phiên bản
"real-time" của cùng những feature mà đường batch tính offline, nên giá trị của nó là cung cấp
tín hiệu tươi với độ trễ thấp.

- Code: `processing/flink_jobs/` (`settings.py`, `events.py`, `windowed_features.py`).
- Deploy: [`deploy/flink.md`](deploy/flink.md) (operator + job) và
  [`deploy/kafka_strimzi.md`](deploy/kafka_strimzi.md) (Kafka).

## Pipeline

```
Kafka(transactions_stream)
  -> [dedup theo event_id]          (variant: dedup, full)
  -> gán watermark event-time       (bounded-out-of-orderness cho late/full)
  -> key_by(customer_id)
  -> tumbling event-time window
  -> aggregate count / sum / avg + late-count
  -> Kafka(transaction_features)
```

Mỗi sự kiện đầu vào mang một `event_timestamp` (event time nghiệp vụ), một `ingest_timestamp`, và
cờ `is_late`; duplicate là các bản lặp cùng `event_id`. Job key theo `customer_id` (cũng là Kafka
key, để giữ thứ tự theo từng customer). Bản ghi thô trên topic `transactions_stream`:

![Bản ghi giao dịch thô trên Kafka topic transactions_stream với event_id, customer_id, is_late](./images/transaction_stream.png)

Hai topic Kafka do Strimzi quản lý — luồng vào `transactions_stream` và luồng feature ra
`transaction_features`:

![Danh sách topic Kafka: transactions_stream và transaction_features](./images/kafka_ui.png)

## Các variant tối ưu

Biến môi trường `FLINK_JOB_VARIANT` chọn tối ưu nào đang bật, nên cùng một code path tạo ra các
job có tên phân biệt (`fraud-features-baseline` … `fraud-features-full`). Giá trị mặc định do
variant quyết định (`processing/flink_jobs/settings.py`):

| Variant   | Dedup | Xử lý late | Xử lý burst |
|-----------|:-----:|:----------:|:-----------:|
| baseline  |   –   |     –      |      –      |
| burst     |   –   |     –      |      ✓      |
| late      |   –   |     ✓      |      –      |
| dedup     |   ✓   |     –      |      –      |
| full      |   ✓   |     ✓      |      ✓      |

### Baseline (không tối ưu)

Tumbling window event-time với dung sai watermark **bằng 0** (`for_monotonous_timestamps`), không
dedup, parallelism 1. Cấu hình này cố tình phơi bày các vấn đề thô: duplicate được **đếm trùng**
trong aggregate, và **sự kiện đến trễ bị drop** (rớt lại sau watermark). Các variant sau mỗi cái
sửa một vấn đề.

### Xử lý burst

Generator đẩy tốc độ phát tăng 8× theo chu kỳ; một đợt burst gây backpressure khi buffer của một
subtask đầy. Biện pháp trong `build_pipeline`:

- **Tăng parallelism** (`FLINK_PARALLELISM=3`) để tải keyed trải ra nhiều subtask / task slot hơn.
- **Phân phối lại theo hash `key_by`** để một source partition nóng được trải ra các window subtask.
- **Buffer-timeout tường minh** (`env.set_buffer_timeout(100)`) — điểm chỉnh đánh đổi latency lấy
  throughput; 100 ms trùng mặc định của Flink, nên cần tăng để thấy khác biệt.

```python
env.set_parallelism(settings.parallelism)
if settings.burst_handling_enabled and settings.buffer_timeout_ms > 0:
    env.set_buffer_timeout(settings.buffer_timeout_ms)
```

Job graph chạy với parallelism 3; cột backpressure/busy cho thấy pipeline hấp thụ được burst mà
không nghẽn:

![Flink job graph fraud-features-full: source → keyed process → tumbling window, parallelism 3, backpressure thấp](./images/streaming_data.png)

Ngay tại đỉnh một đợt burst, operator `KEYED PROCESS` chuyển đỏ (Busy 93%) và source chịu
backpressure 60% — nhưng downstream window/sink vẫn giữ backpressure 0%, tức đợt burst được hấp thụ
ở tầng keyed process thay vì lan ngược làm nghẽn cả pipeline:

![Flink job graph trong đợt burst: KEYED PROCESS Busy 93%, source backpressure 60%, downstream vẫn 0%](./images/data_streaming_02.png)

### Xử lý late arrivals

5% sự kiện đến với `event_timestamp` bị đẩy về quá khứ 30–600s. Baseline drop chúng; variant `late`:

- Dùng **bounded-out-of-orderness watermarks** để watermark trễ sau max event time một dung sai,
  chấp nhận lệch thứ tự nhẹ.
- Thêm **`allowedLateness`** trên window để sự kiện đến sau khi window đã fire vẫn cập nhật kết quả
  thay vì bị drop.

```python
if settings.late_handling_enabled and settings.out_of_orderness_seconds > 0:
    base = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(settings.out_of_orderness_seconds))
else:
    base = WatermarkStrategy.for_monotonous_timestamps()
...
if settings.late_handling_enabled and settings.allowed_lateness_seconds > 0:
    windowed = windowed.allowed_lateness(settings.allowed_lateness_seconds * 1000)
```

Trường `late_event_count` trong record feature xác nhận sự kiện đến trễ được **đếm khi còn trong hạn lateness**; sự kiện
trễ hơn vẫn bị drop:

![Record feature trên transaction_features với late_event_count = 3, xác nhận late arrivals được giữ lại](./images/transaction_feature.png)

### Xử lý duplicates

Generator lặp 2% sự kiện (cùng `event_id`). Variant `dedup` key theo `event_id` và giữ một
**cờ `ValueState` có TTL**: lần xuất hiện đầu được chuyển tiếp và set cờ; mọi lần lặp trong TTL bị
drop. TTL chặn state phình to trên không gian id vô hạn.

```python
descriptor = ValueStateDescriptor("seen_event", Types.BOOLEAN())
ttl_config = (StateTtlConfig.new_builder(Time.seconds(ttl_seconds))
              .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
              .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
              .build())
descriptor.enable_time_to_live(ttl_config)
...
def process_element(self, value, ctx):
    if self._seen.value():
        return                 # duplicate trong TTL -> drop
    self._seen.update(True)
    yield value
```

### Window processing

Tumbling window theo **event-time** tổng hợp sự kiện của mỗi customer; `ProcessWindowFunction` rút
gọn một window thành một record feature:

```python
keyed = stream.key_by(_customer_key, key_type=Types.STRING())
windowed = keyed.window(TumblingEventTimeWindows.of(Time.seconds(settings.window_seconds)))
if settings.late_handling_enabled and settings.allowed_lateness_seconds > 0:
    windowed = windowed.allowed_lateness(settings.allowed_lateness_seconds * 1000)
features = windowed.process(_build_feature_window_function(), output_type=Types.STRING())
features.sink_to(_build_kafka_sink(settings))
```

```python
# processing/flink_jobs/events.py — aggregation thuần, unit-test được
def aggregate_window(customer_id, window_start_ms, window_end_ms, events):
    count = len(events)
    total_amount = round(sum(e.amount for e in events), 2)
    late_count = sum(1 for e in events if e.is_late)
    avg_amount = round(total_amount / count, 2) if count else 0.0
    return {"customer_id": customer_id, "window_start": window_start_ms,
            "window_end": window_end_ms, "event_count": count,
            "total_amount": total_amount, "avg_amount": avg_amount,
            "late_event_count": late_count}
```

Job đang chạy trên Flink Dashboard (Flink 1.20.5), gồm ba operator source → keyed process →
tumbling window/sink:

![Flink Dashboard: job fraud-features-full ở trạng thái RUNNING với chuỗi operator windowing](./images/flink_ui.png)

## Chạy một variant

Job đã deploy chạy variant `full`. Để lấy kết quả của variant khác, sửa
`deploy/flink/flink_deployment.yaml` — đặt `metadata.name`, `FLINK_JOB_VARIANT`, và một
`KAFKA_GROUP_ID` mới — rồi `kubectl apply` và chạy lại producer (`deploy/flink/producer_job.yaml`).
Chạy từng variant một (Kind nhỏ). Xem [`deploy/flink.md`](deploy/flink.md).

## Ghi chú về event-time trên luồng demo hữu hạn

Producer phát một batch hữu hạn, nên sau khi nó kết thúc, watermark đóng băng ở
`maxEventTime − outOfOrderness` và các window cuối không tự fire. Cho demo,
`FLINK_OUT_OF_ORDERNESS_SECONDS` được giữ thấp hơn hẳn khoảng event-time của luồng, và chạy lại
producer sẽ đẩy watermark tiến (sự kiện mới có event-time ≈ hiện tại) nên các window trước đó fire
và feature được phát ra. Trong luồng production liên tục thì đây không phải vấn đề.

---

[← Danh mục tài liệu](README.md)
