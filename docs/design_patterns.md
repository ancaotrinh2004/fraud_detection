# Thiết kế Repository & Design Patterns

Repo được tổ chức để tách bạch mối quan tâm (separation of concerns): mỗi deployable unit là một
package độc lập (`services/*`, `data_generator/`, `pipelines/`, `feature_store/`, `ml/`) có
`pyproject.toml`, test và Dockerfile riêng; manifest deploy nằm dưới `deploy/`, phần văn xuôi nằm
trong `docs/`. Đặt tên nhất quán (file snake_case, các lớp dữ liệu `raw_/stg_/dim_/fact_/feat_`).
Tài liệu này chỉ ra các **design pattern** cụ thể mà code thể hiện.

## Strategy — sink đầu ra có thể thay thế

`data_generator/sinks/base.py` định nghĩa một `Sink` trừu tượng (interface Strategy); `LocalSink`,
`MinioSink` và `KafkaSink` là các strategy cụ thể thay thế nhau được. Generator ghi qua interface
và không cần biết đích là gì — chuyển từ ghi file local sang MinIO hay Kafka chỉ là thay đổi cấu
hình.

```python
class Sink(abc.ABC):
    @abc.abstractmethod
    def write_offline(self, records: list[dict[str, Any]], *, partition_key: str) -> WriteResult: ...
    @abc.abstractmethod
    def write_stream(self, records: list[dict[str, Any]]) -> WriteResult: ...
```

## Factory — chọn strategy từ cấu hình

`data_generator/sinks/factory.py::build_sink(config)` ánh xạ `SinkConfig.kind`
(`local|minio|kafka`) tới `Sink` cụ thể, import từng module cụ thể một cách lazy để dependency
tùy chọn (`boto3`, `kafka-python`) chỉ cần khi thực sự dùng. Điều này gom việc khởi tạo về một
chỗ, tách khỏi các generator.

```python
def build_sink(config: SinkConfig) -> Sink:
    kind = config.kind.lower()
    if kind == "local": ...   # -> LocalSink
    if kind == "minio": ...   # -> MinioSink
    if kind == "kafka": ...   # -> KafkaSink
    raise ValueError(f"unknown sink kind: {config.kind!r}")
```

Cùng dạng **Strategy + Factory** này xuất hiện ở `FLINK_JOB_VARIANT` của streaming job
(baseline/burst/late/dedup/full) và ở các serving runtime thay thế được của KServe.

## Gateway / Adapter — bọc hệ thống ngoài

Các Web API giấu hạ tầng sau các class gateway mỏng để route phụ thuộc vào một interface nhỏ,
không phụ thuộc vào chi tiết bên trong của Feast/Redis/KServe:

- `FeatureService` (`feast_client.py`) adapt online store Feast (blocking) sang API async
  (`asyncio.to_thread`).
- `InferenceClient` (`inference.py`) là gateway tới inference engine KServe, thêm graceful
  degradation (trả `None` khi tắt/không truy cập được).

## Dependency Injection — application state của FastAPI

Cả hai service dựng các collaborator lúc khởi động (lifespan) và gắn vào `app.state`
(`app.state.detector`, `app.state.profile`, feature/inference client), rồi đọc chúng trong các
route handler. Test khai thác điểm nối này để **inject fake** (`tests/conftest.py` tráo vào một
`DriftDetector` trong bộ nhớ / fake Feast + inference client) mà không cần monkeypatch — chính là
xương sống mock-và-fixture đằng sau các con số coverage trong [`testing.md`](testing.md).

## Value Object / config bất biến — frozen dataclass

Config và dữ liệu reference được mô hình hóa thành frozen dataclass (`data_generator/config.py`,
`reference.py::FeatureBins`), nên chúng hashable, so sánh được và an toàn để chia sẻ — ví dụ
`DriftConfig`, `SinkConfig`, `FeatureBins`.

---

[← Danh mục tài liệu](README.md)
