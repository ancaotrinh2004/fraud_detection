"""Feast feature definitions for the fraud detection platform.

Registers the offline DP3 feature table (`gold.feat_customer_total_orders_90d`)
as a Feast feature view so it can be:

* served online (materialized into Redis) for low-latency inference, and
* pulled point-in-time-correct for model training (`get_historical_features`).

Apply with:  cd feature_store/feature_repo && uv run feast apply
"""

from datetime import timedelta

from feast import Entity, FeatureView, Field, PushSource, ValueType
from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import (
    PostgreSQLSource,
)
from feast.types import Float64, Int64

# The entity keyed on the customer natural id (matches gold.dim_customer).
customer = Entity(
    name="customer",
    join_keys=["customer_id"],
    value_type=ValueType.STRING,
    description="A customer of the platform (natural key customer_id).",
)

# Offline source: the DP3 feature table in the Gold warehouse. event_timestamp is
# the Feast point-in-time column; created is Feast's row-creation bookkeeping.
customer_total_orders_90d_source = PostgreSQLSource(
    name="feat_customer_total_orders_90d_source",
    query=(
        "SELECT customer_id, total_orders_90d, total_amount_90d, event_timestamp, created "
        "FROM gold.feat_customer_total_orders_90d"
    ),
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
)

# The feature view exposing the trailing-90-day order features.
customer_total_orders_90d = FeatureView(
    name="customer_total_orders_90d",
    entities=[customer],
    # Long TTL: the offline table is a periodic snapshot, so allow online reads to
    # use the latest materialized values well after the event timestamp.
    ttl=timedelta(days=3650),
    schema=[
        Field(name="total_orders_90d", dtype=Int64),
        Field(name="total_amount_90d", dtype=Float64),
    ],
    online=True,
    source=customer_total_orders_90d_source,
    description="Per-customer trailing 90-day order count and spend.",
)


# --- Streaming features (from the Flink transaction_features topic) -----------
#
# These are pushed in near-real-time by the stream-ingest jobs (see
# feature_store/stream_ingest.py). The PushSource's batch_source is the offline
# landing table, so pushes to OFFLINE land there and historical reads work too.
customer_txn_window_batch_source = PostgreSQLSource(
    name="feat_customer_txn_window_source",
    query=(
        "SELECT customer_id, event_count, total_amount, avg_amount, late_event_count, "
        "event_timestamp, created FROM gold.feat_customer_txn_window"
    ),
    timestamp_field="event_timestamp",
    created_timestamp_column="created",
)

customer_txn_window_push_source = PushSource(
    name="transaction_features_push",
    batch_source=customer_txn_window_batch_source,
)

customer_txn_window_features = FeatureView(
    name="customer_txn_window_features",
    entities=[customer],
    # Short TTL: windowed streaming aggregates go stale fast; only keep the last
    # hour's worth online so old windows expire between pushes.
    ttl=timedelta(hours=1),
    schema=[
        Field(name="event_count", dtype=Int64),
        Field(name="total_amount", dtype=Float64),
        Field(name="avg_amount", dtype=Float64),
        Field(name="late_event_count", dtype=Int64),
    ],
    online=True,
    source=customer_txn_window_push_source,
    description="Per-customer transaction aggregates over a Flink event-time window.",
)
