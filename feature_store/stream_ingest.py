"""Push Flink streaming features into the Feast stores.

Consumes the ``transaction_features`` Kafka topic (per-customer windowed
aggregates emitted by the Flink job) and pushes each batch into a Feast store:

* ``--target online``  → ``FeatureStore.push(..., PushMode.ONLINE)`` → Redis.
* ``--target offline`` → INSERT into the offline landing table
  ``gold.feat_customer_txn_window`` (the PushSource's batch_source). The Postgres
  offline store does not implement ``offline_write_batch``, so the offline job
  writes the table directly; historical retrieval / materialize then work.

Deployed as two Kubernetes Deployments (one per target) — see
``deploy/feast_stream/``. Runs continuously, committing offsets per batch.

Environment:
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_FEATURES_TOPIC (default transaction_features),
    STREAM_INGEST_GROUP (consumer group), FEAST_REPO_PATH (feature repo dir),
    plus the Postgres/Redis Feast env (see feature_store.yaml).
"""

from __future__ import annotations

import argparse
import json
import os
import signal
from datetime import UTC, datetime
from types import FrameType

import pandas as pd
from feast import FeatureStore
from feast.data_source import PushMode
from kafka import KafkaConsumer

#: The Feast push source name (must match definitions.py).
PUSH_SOURCE = "transaction_features_push"
#: The offline landing table (must match the PushSource batch_source).
OFFLINE_TABLE = "gold.feat_customer_txn_window"
#: Feature columns pushed (plus customer_id, event_timestamp, created).
FEATURE_COLUMNS = ("event_count", "total_amount", "avg_amount", "late_event_count")

_running = True


def _stop(_signum: int, _frame: FrameType | None) -> None:
    """Flip the run flag so the consumer loop exits cleanly on SIGTERM/SIGINT."""
    global _running
    _running = False


def _to_row(message: dict) -> dict:
    """Convert one Kafka feature message into a Feast/warehouse row.

    ``window_end`` (epoch ms) becomes the Feast point-in-time ``event_timestamp``.
    """
    event_ts = datetime.fromtimestamp(message["window_end"] / 1000, tz=UTC).replace(
        tzinfo=None
    )
    return {
        "customer_id": message["customer_id"],
        "event_count": int(message["event_count"]),
        "total_amount": float(message["total_amount"]),
        "avg_amount": float(message["avg_amount"]),
        "late_event_count": int(message["late_event_count"]),
        "event_timestamp": event_ts,
        "created": datetime.now(UTC).replace(tzinfo=None),
    }


def _warehouse_engine():
    """Build a SQLAlchemy engine for the offline warehouse from the Feast env."""
    from sqlalchemy import create_engine

    host = os.environ["FEAST_PG_HOST"]
    port = os.environ.get("FEAST_PG_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "fraud_warehouse")
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASSWORD"]
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")


def _push_online(store: FeatureStore, frame: pd.DataFrame) -> None:
    """Push a batch to the Feast online store (Redis)."""
    store.push(PUSH_SOURCE, frame, to=PushMode.ONLINE)


def _write_offline(engine, frame: pd.DataFrame) -> None:
    """Append a batch to the offline landing table in PostgreSQL."""
    schema, table = OFFLINE_TABLE.split(".", 1)
    frame.to_sql(table, engine, schema=schema, if_exists="append", index=False)


def main() -> None:
    """Consume the features topic and push each batch to the chosen store."""
    parser = argparse.ArgumentParser(description="Push Flink stream features into Feast.")
    parser.add_argument("--target", choices=["online", "offline"], required=True)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--poll-timeout-ms", type=int, default=2000)
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    topic = os.environ.get("KAFKA_FEATURES_TOPIC", "transaction_features")
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    group = os.environ.get("STREAM_INGEST_GROUP", f"feast-stream-{args.target}")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap.split(","),
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=args.poll_timeout_ms,
    )

    store = FeatureStore(repo_path=os.environ.get("FEAST_REPO_PATH", "feature_repo"))
    engine = _warehouse_engine() if args.target == "offline" else None
    print(f"[stream-ingest] target={args.target} topic={topic} group={group} — consuming...")

    total = 0
    while _running:
        batch: list[dict] = []
        for message in consumer:
            batch.append(_to_row(message.value))
            if len(batch) >= args.batch_size or not _running:
                break
        if not batch:
            continue
        frame = pd.DataFrame(batch)
        if args.target == "online":
            _push_online(store, frame)
        else:
            _write_offline(engine, frame)
        consumer.commit()
        total += len(frame)
        print(f"[stream-ingest] pushed {len(frame)} rows to {args.target} (total={total})")

    consumer.close()
    print(f"[stream-ingest] stopped. total pushed to {args.target}: {total}")


if __name__ == "__main__":
    main()
