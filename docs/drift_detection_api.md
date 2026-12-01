# Drift Detection API

Model được train trên phân phối dữ liệu của quá khứ; khi dữ liệu đến trôi khỏi phân phối đó, chất
lượng dự đoán âm thầm xuống cấp. Service FastAPI async này score **drift phân phối feature** thời
gian thực bằng **Population Stability Index (PSI)**: một batch vector feature của cửa sổ hiện tại
được so với một **reference profile** đã bake (dựng một lần từ bảng feature gold offline) và mỗi
feature được giám sát được phân loại `stable` / `moderate_drift` / `significant_drift`.

- Source: `services/drift_detection_api/`
- Image: `fraud/drift-detection-api:0.1.0` (multi-stage, runtime ~230 MB)
- Deploy vào namespace `ml-serving` — xem [`drift_detection_api.md`](deploy/drift_detection_api.md).

## Endpoints

| Method | Path | Mục đích |
|--------|------|----------|
| GET | `/healthz` | Liveness — luôn OK nếu process còn sống. |
| GET | `/readyz` | Readiness — reference profile đã nạp với các feature giám sát (ngược lại 503). |
| GET | `/reference` | Tóm tắt reference-profile (source, `n_reference`, số bin mỗi feature). |
| POST | `/drift` | Score PSI drift cho một batch observation. |

Request / response của `POST /drift`:

```json
// request
{ "observations": [ {"total_orders_90d": 4, "total_amount_90d": 132.5}, ... ] }

// response
{
  "n_observations": 500,
  "drifted": false,
  "status": "stable",
  "features": [
    {"feature": "total_orders_90d", "psi": 0.021, "status": "stable", "drifted": false, "n_samples": 500},
    {"feature": "total_amount_90d", "psi": 0.184, "status": "moderate_drift", "drifted": false, "n_samples": 500}
  ]
}
```

## Metric drift PSI

Với mỗi feature, các giá trị hiện tại được xếp vào các bin histogram của reference và so với các
tỉ lệ reference:

$$
PSI = Σ_i (obs_i − exp_i) \times ln\frac{obs_i}{exp_i}
$$

Cả hai tỉ lệ được Laplace-smoothing bằng một epsilon nhỏ (`DDA_PSI_EPSILON`, mặc định `1e-6`) để
một bin rỗng không bao giờ làm logarithm bùng nổ. Ngưỡng (chuẩn ngành):

| PSI | Status | `drifted` |
|-----|--------|-----------|
| `< 0.10` | `stable` | false |
| `0.10 – 0.25` | `moderate_drift` | false |
| `≥ 0.25` | `significant_drift` | **true** |

`drifted` cấp batch là true khi **bất kỳ** feature giám sát nào là `significant_drift`; `status` là
status tệ nhất theo từng feature. `np.digitize` kẹp các giá trị ngoài biên vào bin đầu/cuối, nên
giá trị production ngoài dải được xử lý nhẹ nhàng.

## Reference profile

`services/drift_detection_api/reference_profile.json` giữ, theo từng feature, `bin_edges` histogram
bên trong và `expected_proportions` reference:

- `total_orders_90d` — bin số nguyên tự nhiên `1,2,3,4,5,6,7,8+` (đuôi mở).
- `total_amount_90d` — bin equal-frequency (decile), mỗi bin ~10% khối lượng.

Nó được dựng lại bằng `scripts/build_reference_profile.py`, đọc bảng feature gold
(`gold.feat_customer_total_orders_90d`, 117,075 dòng) từ PostgreSQL và tính bin bằng NumPy.
Credential đến từ env `POSTGRES_*` (không bao giờ hard-code).

## Thiết kế async

PSI scoring là NumPy thuần và CPU-bound. `DriftDetector.detect()` offload nó sang một worker thread
bằng `asyncio.to_thread`, nên batch lớn không bao giờ block event loop — cùng pattern async như
Feature Retrieval API ([`feature_retrieval_api.md`](feature_retrieval_api.md)).

## Validation pydantic & healthcheck

- `DriftRequest.observations` bị ràng buộc `min_length=1`, `max_length=100000` — một batch rỗng
  hoặc quá lớn bị từ chối bằng HTTP 422 trước khi score.
- `/healthz` (liveness) và `/readyz` (readiness) backing cho probe k8s; `/readyz` trả 503 nếu
  reference profile nạp thất bại.

## Cấu hình (env, prefix `DDA_`)

| Env var | Default | Ý nghĩa |
|---------|---------|---------|
| `DDA_REFERENCE_PATH` | `reference_profile.json` | Đường dẫn tới reference profile đã bake. |
| `DDA_FEATURES` | `["total_orders_90d","total_amount_90d"]` | Feature cần giám sát. |
| `DDA_PSI_WARN` | `0.1` | Ngưỡng moderate-shift. |
| `DDA_PSI_ALERT` | `0.25` | Ngưỡng significant-drift. |
| `DDA_PSI_EPSILON` | `1e-6` | Laplace smoothing mỗi bin. |

## Testing

uv project độc lập. Chạy:

```bash
cd services/drift_detection_api
uv run pytest
```

**34 test, coverage 100%** (`tests/test_drift.py` cho toán PSI + detector, `tests/test_api.py` cho
các route, `tests/test_properties.py` cho property-based idempotency bằng hypothesis).
Equivalence-partitioning / boundary-value trên batch size: batch rỗng → 422 (biên dưới ngoài),
1 observation → biên dưới hợp lệ, vượt `MAX_OBSERVATIONS` → 422 (biên trên ngoài). Xem thêm
[`testing.md`](testing.md) cho mutation testing (mutmut 95.7%) và property-based testing trên module này.

![Output pytest của drift_detection_api: 34 passed, coverage TOTAL 100%](./images/drift_detection_api_coverage.png)

---

[← Danh mục tài liệu](README.md)
