# Validation & Verification

Tài liệu này tập hợp năm kỹ thuật kiểm thử áp dụng cho hai Web API FastAPI
(`services/feature_retrieval_api`, `services/drift_detection_api`). Ý tưởng xuyên suốt: không chỉ
"có test", mà chứng minh test *đủ mạnh* — bằng coverage, phân tích biên, mutation testing và
property-based testing. Mọi thứ chạy cục bộ qua `uv`.

| Kỹ thuật | Ở đâu | Kết quả |
|----------|-------|---------|
| Unit test, coverage > 90%, fixtures + mocks | cả hai service | drift **100%** (34 test), feature-retrieval **98%** (23 test) |
| Equivalence partitioning + boundary value analysis | cả hai service | phân vùng/biên của batch size & id length |
| Mutation testing | PSI core của drift | **95.7%** (112/117 mutant bị giết) |
| Idempotency (property-based) | PSI core của drift | scoring xác định & bất biến thứ tự |
| Load test → báo cáo SLA HTML | feature-retrieval | 0% lỗi (xem [Feature Retrieval API](feature_retrieval_api.md#load-test--sla-locust)) |

## Unit test & coverage (fixtures + mocks)

Cả hai service là package Python thuần, unit test không cần hạ tầng: fixture dựng app/detector
trong bộ nhớ và các hệ thống ngoài được fake.

- **Drift Detection API** — `tests/conftest.py` dựng một `DriftDetector` từ một `ReferenceProfile`
  nhỏ trong bộ nhớ và một `TestClient` mà detector được tráo bằng fixture, nên không cần Postgres /
  file JSON baked.
- **Feature Retrieval API** — `tests/conftest.py` inject một **fake Feast store** và một **fake
  inference client** (mock) để các route async chạy được mà không cần Redis hay KServe.

```bash
uv run --directory services/drift_detection_api \
  pytest --cov=drift_detection_api --cov-report=term-missing
uv run --directory services/feature_retrieval_api \
  pytest --cov=feature_retrieval_api --cov-report=term-missing
```

Kết quả: drift **176/176 stmts = 100%**, feature-retrieval **98%** — cả hai > 90%.

![Coverage của drift_detection_api: TOTAL 100%](./images/drift_detection_api_coverage.png)

![Coverage của feature_retrieval_api: TOTAL 98%](./images/feature_api_tests_coverage.png)

## Equivalence partitioning (EP) + boundary value analysis (BVA)

Miền input được chia thành phân vùng hợp lệ/không hợp lệ và test chạm biên của từng phân vùng, dùng
`pytest.mark.parametrize`:

- **Drift API — batch size** (`DriftRequest`, `min_length=1`, `max_length=100000`):
  - `test_request_batch_size_bounds` parametrize trên `[0, MAX_OBSERVATIONS + 1]` — hai biên không
    hợp lệ (ngay dưới min, ngay trên max) → HTTP 422.
  - `test_drift_single_observation_batch` — biên dưới hợp lệ (1 dòng).
- **Feature Retrieval API — độ dài `customer_id`** (`1..MAX_ID_LEN`):
  - `test_features_id_validation` parametrize trên `["", "C" * (MAX_ID_LEN + 1)]` — biên rỗng và quá
    dài (không hợp lệ) → 422; id 1 ký tự hợp lệ chạm biên dưới của phân vùng hợp lệ.
- Phân vùng giá trị của chính verdict drift: **stable** (khớp reference), **significant** (dồn hết
  vào một bin), **no-data** (thiếu feature), và **tail clamp** (giá trị ngoài biên bin).

## Mutation testing (mutmut)

Mutation testing kiểm chứng rằng test thực sự *bắt* được bug, không chỉ chạy qua code. `mutmut` sửa
source từng thay đổi nhỏ một (một "mutant") và chạy lại test; mutant nào không test nào bắt thì
"survived" và đánh dấu điểm yếu.

Đối tượng: **PSI scoring core** `drift_detection_api/drift.py` — module logic đậm đặc. Config nằm
trong `pyproject.toml` `[tool.mutmut]`: copy cả package (để import resolve) nhưng chỉ mutate
`drift.py`, và giết mutant bằng các suite logic thuần (`test_drift.py` + `test_properties.py`).

```bash
uv run --directory services/drift_detection_api mutmut run
uv run --directory services/drift_detection_api mutmut results
```

**Kết quả: 112 / 117 mutant bị giết = 95.7%.** 5 mutant sống sót là **equivalent mutant** không thể
đổi hành vi:

- 4× thay `np.array(..., dtype=float)` thành `dtype=None` / bỏ dtype — NumPy vốn tự suy `float64`
  từ số Python, nên kết quả y hệt.
- 1× `round(psi, 6)` → `round(psi, 7)` — giá trị PSI của ta không bao giờ khác ở chữ số thứ 7.

Để `mutmut` điều khiển pytest sạch, `addopts` của pytest ở drift service bị làm rỗng (coverage
chuyển sang opt-in qua cờ `--cov` tường minh ở trên), vì `mutmut` không nhận cờ `--cov`.

## Idempotency bằng property-based testing (hypothesis)

PSI scoring là "prediction" của drift service, nên `tests/test_properties.py` dùng `hypothesis` sinh
hàng trăm batch observation và assert các bất biến — chứng minh model prediction *nhất quán qua các
lần chạy*:

- **`test_detect_is_idempotent`** — score cùng một batch hai lần cho verdict giống hệt (detector
  không giữ state mutable).
- **`test_detect_is_order_invariant`** — batch bị xáo trộn cho ra PSI y như cũ (score chỉ phụ thuộc
  phân phối giá trị, không phụ thuộc thứ tự dòng).
- **`test_psi_self_comparison_is_zero`** — `PSI(x, x) == 0` với mọi phân phối.
- **`test_psi_is_non_negative`** và **`test_psi_is_symmetric`** — PSI ≥ 0 và đối xứng khi hoán đổi
  expected/observed.

```bash
uv run --directory services/drift_detection_api pytest tests/test_properties.py -q
```

## Load test (locust)

Chi tiết trong [Feature Retrieval API](feature_retrieval_api.md#load-test--sla-locust): một `locust`
`FastHttpUser` gọi `/features`, `/predict` và `/healthz`; một lần chạy headless 50 user / 60s tạo ra
báo cáo SLA HTML (0% lỗi, ~78 req/s, `/features` p95 590 ms, `/predict` p95 1800 ms).

![Báo cáo SLA locust — thống kê request, 0% failures](./images/loadtest_feature_api_01.png)

![Báo cáo SLA locust — biểu đồ latency percentile](./images/loadtest_feature_api_02.png)

---

[← Danh mục tài liệu](README.md)
