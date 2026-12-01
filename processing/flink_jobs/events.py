"""Parsing, event-time extraction and feature aggregation for the stream.

The streaming generator's Kafka sink publishes one JSON document per
transaction (see ``data_generator.streaming_generator``), keyed by
``customer_id``. Every event carries an ``event_timestamp`` (business event
time) and an ``ingest_timestamp`` (when it entered the stream); late events have
``is_late=True`` and an ``event_timestamp`` earlier than their
``ingest_timestamp``. Duplicates repeat an existing ``event_id``.

All functions here are pure and side-effect-free so they are unit-testable
without a Flink runtime (see ``tests/processing/flink_jobs``).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone  # noqa: UP017 (runtime image is py3.10; no datetime.UTC)
from typing import Any

# Fields required in every inbound event, mirroring the streaming generator.
_REQUIRED_FIELDS: tuple[str, ...] = (
    "event_id",
    "transaction_id",
    "customer_id",
    "amount",
    "event_timestamp",
)


@dataclass(frozen=True)
class TransactionEvent:
    """A single inbound streaming transaction, parsed from its JSON wire form.

    Attributes:
        event_id: Stable event identifier; repeats across injected duplicates
            (the dedup key).
        transaction_id: Transaction identifier.
        customer_id: Transacting customer (also the Kafka key / window key).
        amount: Transaction amount.
        event_time_ms: Business event time as epoch milliseconds (the value the
            watermark strategy and event-time windows key off).
        is_late: True if the generator marked this event as a late arrival.
    """

    event_id: str
    transaction_id: str
    customer_id: str
    amount: float
    event_time_ms: int
    is_late: bool = False


def _to_epoch_ms(raw: str) -> int:
    """Parse an ISO-8601 timestamp into epoch milliseconds (UTC).

    Args:
        raw: An ISO-8601 timestamp string. Naive inputs are assumed to be UTC.

    Returns:
        Epoch milliseconds.

    Raises:
        ValueError: If the string is not a valid ISO-8601 timestamp.
    """
    parsed = datetime.fromisoformat(raw)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)  # noqa: UP017
    return int(parsed.astimezone(timezone.utc).timestamp() * 1000)  # noqa: UP017


def parse_event(raw: str) -> TransactionEvent:
    """Parse a JSON transaction message into a :class:`TransactionEvent`.

    Args:
        raw: The JSON document as published to Kafka.

    Returns:
        The parsed, typed event.

    Raises:
        ValueError: If the JSON is malformed or a required field is missing.
    """
    try:
        data: dict[str, Any] = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"malformed transaction JSON: {exc}") from exc

    missing = [name for name in _REQUIRED_FIELDS if name not in data]
    if missing:
        raise ValueError(f"transaction event missing fields: {missing}")

    return TransactionEvent(
        event_id=str(data["event_id"]),
        transaction_id=str(data["transaction_id"]),
        customer_id=str(data["customer_id"]),
        amount=float(data["amount"]),
        event_time_ms=_to_epoch_ms(str(data["event_timestamp"])),
        is_late=bool(data.get("is_late", False)),
    )


def aggregate_window(
    customer_id: str,
    window_start_ms: int,
    window_end_ms: int,
    events: list[TransactionEvent],
) -> dict[str, Any]:
    """Reduce a window's worth of a customer's events into a feature record.

    Args:
        customer_id: The window key.
        window_start_ms: Inclusive window start, epoch ms.
        window_end_ms: Exclusive window end, epoch ms.
        events: The events assigned to this window for this customer.

    Returns:
        A feature mapping with the per-customer aggregates for the window.
    """
    count = len(events)
    total_amount = round(sum(event.amount for event in events), 2)
    late_count = sum(1 for event in events if event.is_late)
    avg_amount = round(total_amount / count, 2) if count else 0.0
    return {
        "customer_id": customer_id,
        "window_start": window_start_ms,
        "window_end": window_end_ms,
        "event_count": count,
        "total_amount": total_amount,
        "avg_amount": avg_amount,
        "late_event_count": late_count,
    }


def feature_to_json(feature: dict[str, Any]) -> str:
    """Serialize a windowed feature record to a compact JSON string.

    Args:
        feature: A feature mapping from :func:`aggregate_window`.

    Returns:
        The JSON document to publish to the features topic.
    """
    return json.dumps(feature, separators=(",", ":"))
