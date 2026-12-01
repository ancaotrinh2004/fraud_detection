# Feature Store — Feast

Feast là "cây cầu" giữa hai thế giới của cùng một feature: bản **offline** (dùng để train, cần
đúng point-in-time và có thể quét cả lịch sử) và bản **online** (dùng để inference, cần trả về
theo id trong vài mili-giây). Feast đăng ký bảng feature offline mà DP3 sinh ra, materialize nó
vào một online store (Redis), rồi phục vụ cùng một định nghĩa feature cho cả hai đường. Redis được
deploy theo [`deploy/redis.md`](deploy/redis.md).

## Kiến trúc (tái dùng hạ tầng nền tảng)

```
 gold.feat_customer_total_orders_90d   ──(feast materialize)──▶   Redis
        (OFFLINE store: Postgres)                              (ONLINE store)
                    │                                                │
     get_historical_features (point-in-time, training)   get_online_features (inference)
```

| Component Feast | Được backing bởi |
|-----------------|------------------|
| **Registry**      | PostgreSQL database `feast` (SQL registry — chia sẻ được cho feature server sau này) |
| **Offline store** | PostgreSQL `fraud_warehouse`, schema `gold` (bảng DP3 `feat_customer_total_orders_90d`) |
| **Online store**  | **Redis** trong namespace `ml-serving` |

Feast **không** phải một dịch vụ deployable riêng: nó chạy dạng SDK từ một uv project độc lập
(`feature_store/`, có `pyproject.toml` + venv riêng, vì Feast ghim numpy≥2 / pyarrow≥21 xung đột
với stack bị Flink chặn ở root).

## Bố cục repo

```
feature_store/
  pyproject.toml            # uv project độc lập (feast[postgres,redis] + psycopg2)
  feature_repo/
    feature_store.yaml      # registry=Postgres(feast), offline=Postgres(gold), online=Redis
    definitions.py          # entity `customer` + feature view `customer_total_orders_90d`
    retrieval_demo.py       # demo retrieval online + historical
```

Secret không inline: `feature_store.yaml` dùng thay thế `${ENV_VAR}`; giá trị đến từ `.env` ở root
cộng vài override host của Feast.

## Entity & feature view

- **Entity** `customer` — join key `customer_id` (khớp `gold.dim_customer`).
- **Feature view** `customer_total_orders_90d` — feature `total_orders_90d` (Int64) và
  `total_amount_90d` (Float64); source là một SQL query trên `gold.feat_customer_total_orders_90d`;
  `event_timestamp` là cột point-in-time và `created` là cột row-creation của Feast.

**Lựa chọn TTL.** `ttl = 3650 ngày`. Bảng DP3 là một **full snapshot định kỳ** (mọi dòng chia sẻ
`event_timestamp` của batch). TTL dài nghĩa là `materialize-incremental` luôn lấy snapshot mới nhất
và online read tiếp tục phục vụ nó — phù hợp cho một aggregate thay đổi chậm. Với feature biến
động nhanh, đặt TTL bằng nhịp recompute (ví dụ `1 ngày`) để giá trị cũ hết hạn giữa các lần chạy.

## Setup & materialize (chạy một lần)

Điều kiện: PostgreSQL truy cập được tại `localhost:5432` (Kind NodePort), Redis đã deploy
([`deploy/redis.md`](deploy/redis.md)) và đã port-forward, database `feast` đã tạo.

```bash
# 0. Một lần: database registry của Feast.
kubectl exec -n data-platform deploy/postgres -- env PGPASSWORD=fraud_pass_dev \
  psql -U fraud -d fraud_warehouse -c "CREATE DATABASE feast"

# 1. Truy cập online store từ host.
kubectl port-forward -n ml-serving svc/redis 6379:6379 &

# 2. Env cho Feast (secret từ .env; host trỏ tới endpoint host-reachable).
set -a; . ./.env; set +a
export FEAST_PG_HOST=localhost FEAST_PG_PORT=5432 FEAST_REDIS_CONNECTION=localhost:6379

# 3. Đăng ký definitions và materialize offline -> online.
cd feature_store/feature_repo
uv run feast apply
uv run feast materialize-incremental "$(date -u +%Y-%m-%dT%H:%M:%S)"
```

`feast apply` đăng ký feature view; materialize nạp **117 075** dòng entity vào Redis
(`redis-cli dbsize` → 117075):

![Terminal feast apply + materialize-incremental thành công](./images/feast_apply.png)

## Retrieval (kiểm tra)

```bash
cd feature_store/feature_repo
uv run python retrieval_demo.py CUST_51314
```

Output cho thấy hai store trả về **cùng giá trị** — online (Redis) khớp historical (Postgres
point-in-time):

```
ONLINE (Redis) for CUST_51314:
  total_orders_90d = 5
  total_amount_90d = 186.21
HISTORICAL (Postgres, point-in-time):
 customer_id event_timestamp  total_orders_90d  total_amount_90d
  CUST_51314      2026-07-05                 5            186.21
```

![Demo retrieval: online (Redis) và historical (Postgres) trả cùng giá trị](./images/retrival_demo.png)

Các bảng registry của Feast nằm trong database `feast` của Postgres (SQL registry):

![Các bảng SQL registry của Feast trong PostgreSQL](./images/feast_diagram.png)

Việc materialize được lặp lại tự động bằng DAG Airflow `materialize_offline_to_online`
(`feast_apply` → `materialize_incremental`):

![Airflow DAG materialize_offline_to_online chạy thành công](./images/dags_materialize_offline_to_online.png)

## Kiểm tra ở mức API

```bash
# Online store đã có dữ liệu.
kubectl exec -n ml-serving deploy/redis -- redis-cli dbsize        # -> 117075

# SQL registry có feature view.
kubectl exec -n data-platform deploy/postgres -- env PGPASSWORD=fraud_pass_dev \
  psql -U fraud -d feast -tAc "select feature_view_name from feature_views"
# -> customer_total_orders_90d
```

## Streaming features (Flink → Feast)

Một feature view thứ hai, `customer_txn_window_features`, mang các aggregate windowed theo từng
customer do Flink job phát ra trên topic `transaction_features` (`event_count`, `total_amount`,
`avg_amount`, `late_event_count`). Nó dùng một Feast **PushSource** mà `batch_source` là bảng
landing offline `gold.feat_customer_txn_window`. TTL của nó là **1 giờ** — aggregate streaming
windowed cũ nhanh, nên window cũ hết hạn giữa các lần push.

Hai Kubernetes Deployment (`feature_store/stream_ingest.py`, image `fraud/feast:0.1.0`) liên tục
consume topic và push từng batch:

- `feast-stream-online` → `FeatureStore.push(PushMode.ONLINE)` → Redis.
- `feast-stream-offline` → INSERT vào `gold.feat_customer_txn_window` (offline store Postgres không
  hiện thực `offline_write_batch`).

Deploy + kiểm tra trong [`deploy/feast_stream.md`](deploy/feast_stream.md). Cả hai job hút cạn
topic (lag → 0) push **2000** dòng mỗi cái; online read của `customer_txn_window_features` trả về
giá trị đã push.

---

[← Danh mục tài liệu](README.md)
