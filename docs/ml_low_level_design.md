# Low-level ML Design — 5 Class chính

Trọng tâm của phần ML là **serving một model fraud-detection online**: lấy feature của một khách,
score chúng, và canh chừng drift. Năm class dưới đây gánh toàn bộ đường đi end-to-end đó. Mỗi mục
liệt kê trách nhiệm và chữ ký (signature) các method public (docstring tiếng Anh nằm cùng code).

## `FraudPredictor` — inference engine

`services/inference_predictor/inference_predictor/model.py`. Một KServe custom predictor
(subclass của `kserve.Model`) phục vụ xác suất gian lận từ model XGBoost đăng ký trong MLflow, có
thể chọn theo version/alias mà không cần rebuild.

```python
class FraudPredictor(kserve.Model):
    def __init__(self, name: str, config: PredictorConfig) -> None: ...
    def load(self) -> bool: ...
    def predict(self, payload: dict[str, Any],
                headers: dict[str, str] | None = None) -> dict[str, Any]: ...
```

- `load()` — nạp model lazy qua `mlflow.xgboost` (expose `predict_proba`) và bật readiness.
  `predict()` — ánh xạ request KServe v1 `{"instances": [[...]]}` sang các cột feature có thứ tự
  và trả `{"predictions": [P(fraud), ...]}`.

## `FeatureService` — lấy feature online

`services/feature_retrieval_api/feature_retrieval_api/feast_client.py`. Bọc online store Feast
(Redis) và expose cho API async, chạy lời gọi Feast SDK blocking trong một worker thread.

```python
class FeatureService:
    def __init__(self, repo_path: str, feature_refs: list[str], entity_key: str) -> None: ...
    async def get_features(self, customer_id: str) -> tuple[dict[str, Any], bool]: ...
    async def ready(self) -> None: ...
```

- `get_features()` — trả `(feature_dict, found)` cho một entity key, offload qua
  `asyncio.to_thread`. `ready()` — readiness probe chạm store.

## `InferenceClient` — gateway tới engine

`services/feature_retrieval_api/feature_retrieval_api/inference.py`. Client mà Feature Retrieval
API dùng để gọi `FraudPredictor` qua HTTP, có graceful degradation khi engine không truy cập
được.

```python
class InferenceClient:
    def __init__(self, url: str, timeout_seconds: float, feature_order: list[str]) -> None: ...
    @property
    def enabled(self) -> bool: ...
    async def predict(self, features: dict[str, float | int | None]) -> float | None: ...
```

- `predict()` — dựng vector instance có thứ tự, POST tới endpoint KServe, trả `P(fraud)` hoặc
  `None` nếu inference bị tắt/không khả dụng.

## `DriftDetector` — scoring drift thời gian thực

`services/drift_detection_api/drift_detection_api/drift.py`. Score một batch observation so với
reference profile bằng PSI (xem [`testing.md`](testing.md) cho độ phủ mutation/property của nó).

```python
class DriftDetector:
    def __init__(self, profile: ReferenceProfile, features: list[str],
                 psi_warn: float, psi_alert: float, epsilon: float) -> None: ...
    def psi(self, expected: np.ndarray, observed: np.ndarray) -> float: ...
    def detect_sync(self, observations: list[dict[str, float]]
                    ) -> tuple[list[FeatureDrift], bool, str]: ...
    async def detect(self, observations: list[dict[str, float]]
                     ) -> tuple[list[FeatureDrift], bool, str]: ...
    def ready(self) -> None: ...
```

- `psi()` — Population Stability Index có epsilon-smoothing giữa hai vector tỉ lệ.
  `detect_sync()`/`detect()` — score mọi feature và trả `(results, any_drift, worst_status)`;
  `detect()` là bản async chạy ngoài event loop.

## `ReferenceProfile` — baseline lúc train

`services/drift_detection_api/drift_detection_api/reference.py`. Snapshot bất biến của phân phối
feature lúc train (bin edges + expected proportions) mà `DriftDetector` so sánh, kèm value object
`FeatureBins`.

```python
class ReferenceProfile:
    def __init__(self, source: str, n_reference: int,
                 features: dict[str, FeatureBins]) -> None: ...
    @classmethod
    def load(cls, path: str | Path) -> "ReferenceProfile": ...
    @property
    def feature_names(self) -> list[str]: ...
    def bins(self, feature: str) -> FeatureBins | None: ...
    def summary(self) -> dict[str, int]: ...
```

- `load()` — đọc file `reference_profile.json` đã baked và validate. `bins()` — định nghĩa bin theo
  từng feature (hoặc `None` nếu không giám sát).

---

[← Danh mục tài liệu](README.md)
