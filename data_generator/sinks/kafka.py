"""Kafka sink: publishes streaming events to a topic.

Used once Kafka/Strimzi is deployed. ``kafka-python`` is imported
lazily so the base package works without it. The bootstrap servers are read from
an environment variable named in the config.
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime
from typing import Any

from data_generator.sinks.base import Sink, WriteResult


def _json_default(value: Any) -> str:
    """Serialize datetimes/dates to ISO-8601 for JSON payloads."""
    if isinstance(value, datetime | date):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


class KafkaSink(Sink):
    """Publish streaming events as JSON to a Kafka topic."""

    def __init__(
        self,
        *,
        topic: str,
        bootstrap_servers_env: str = "KAFKA_BOOTSTRAP_SERVERS",
        key_field: str = "customer_id",
    ) -> None:
        """Initialise the sink and connect the producer.

        Args:
            topic: Destination topic.
            bootstrap_servers_env: Env var with comma-separated broker addresses.
            key_field: Record field used as the partition key (for ordering per
                customer).

        Raises:
            RuntimeError: If ``kafka-python`` is missing or brokers are unset.
        """
        try:
            from kafka import KafkaProducer  # noqa: PLC0415 (lazy: optional dependency)
        except ImportError as exc:  # pragma: no cover - exercised only without kafka
            raise RuntimeError(
                "KafkaSink requires kafka-python. Install with: "
                "uv add --optional external kafka-python"
            ) from exc

        bootstrap = os.environ.get(bootstrap_servers_env)
        if not bootstrap:
            raise RuntimeError(f"Kafka brokers missing; set {bootstrap_servers_env}")

        self._topic = topic
        self._key_field = key_field
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap.split(","),
            value_serializer=lambda v: json.dumps(v, default=_json_default).encode("utf-8"),
            key_serializer=lambda k: str(k).encode("utf-8"),
            acks="all",
        )

    def write_offline(self, records: list[dict[str, Any]], *, partition_key: str) -> WriteResult:
        """Not supported: Kafka is the streaming destination.

        Raises:
            NotImplementedError: Always; use the MinIO sink for offline data.
        """
        raise NotImplementedError("KafkaSink is streaming-only; use MinioSink for offline data")

    def write_stream(self, records: list[dict[str, Any]]) -> WriteResult:
        """Produce events to the topic in order, then flush.

        Args:
            records: Ordered event mappings.

        Returns:
            A :class:`WriteResult` for the topic.
        """
        for record in records:
            key = record.get(self._key_field)
            self._producer.send(self._topic, key=key, value=record)
        self._producer.flush()
        return WriteResult(destination=f"kafka://{self._topic}", record_count=len(records))

    def close(self) -> None:
        """Close the underlying producer."""
        self._producer.close()
