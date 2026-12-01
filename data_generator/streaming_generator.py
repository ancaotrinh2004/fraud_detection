"""Streaming transaction generator.

Produces an ordered event stream for real-time processing, injecting the three
streaming data-quality problems:

1. **Burst** — the emission rate spikes periodically (bursty inter-arrival gaps).
2. **Late arrivals** — a fraction of events carry an ``event_timestamp`` earlier
   than their ``ingest_timestamp`` (out-of-order relative to event time).
3. **Duplicates** — a configurable fraction of exact-duplicate events.

Each event keeps both an ``event_timestamp`` (business event time) and an
``ingest_timestamp`` (when it entered the stream) so downstream Flink jobs can
reason about watermarks and lateness.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone  # noqa: UP017 (image py3.10; no datetime.UTC)
from typing import Any

import numpy as np

from data_generator.config import StreamingConfig
from data_generator.problems import (
    apply_late_arrivals,
    cumulative_event_times,
    inject_duplicates,
)


class StreamingGenerator:
    """Generate an ordered event stream from a :class:`StreamingConfig`."""

    def __init__(self, config: StreamingConfig) -> None:
        """Initialise the generator.

        Args:
            config: Streaming generator configuration.
        """
        self._config = config
        self._rng = np.random.default_rng(config.seed)

    def generate(self) -> list[dict[str, Any]]:
        """Generate the event stream with bursts, late arrivals and duplicates.

        Returns:
            Events in emission order. Late events have ``is_late=True`` and an
            ``event_timestamp`` earlier than their ``ingest_timestamp``;
            duplicates repeat an existing ``event_id``.
        """
        cfg = self._config
        rng = self._rng
        n = cfg.n_events
        hc = cfg.high_cardinality

        # 1. Bursty emission schedule (ingest timestamps).
        ingest_times = cumulative_event_times(
            start=datetime.now(timezone.utc),  # noqa: UP017
            count=n,
            base_rate_per_second=cfg.base_rate_per_second,
            every_n_events=cfg.burst.every_n_events,
            burst_multiplier=cfg.burst.burst_multiplier,
            burst_length_events=cfg.burst.burst_length_events,
        )

        customer_ids = rng.integers(0, hc.n_customers, size=n)
        product_ids = rng.integers(0, hc.n_products, size=n)
        merchant_ids = rng.integers(0, hc.n_merchants, size=n)
        amounts = np.round(rng.lognormal(mean=3.0, sigma=1.1, size=n), 2)
        currencies = rng.choice(cfg.currencies, size=n)
        payment_methods = rng.choice(cfg.payment_methods, size=n)

        events: list[dict[str, Any]] = []
        for i in range(n):
            ingest_ts = ingest_times[i]
            events.append(
                {
                    "event_id": uuid.uuid4().hex,
                    "transaction_id": uuid.uuid4().hex,
                    "customer_id": f"CUST_{int(customer_ids[i])}",
                    "product_id": f"PROD_{int(product_ids[i])}",
                    "merchant_id": f"MERCH_{int(merchant_ids[i])}",
                    "amount": float(amounts[i]),
                    "currency": str(currencies[i]),
                    "payment_method": str(payment_methods[i]),
                    "event_timestamp": ingest_ts,
                    "ingest_timestamp": ingest_ts,
                    "is_late": False,
                }
            )

        # 2. Late arrivals: move event_timestamp of a fraction into the past.
        apply_late_arrivals(
            events,
            rate=cfg.late_arrival.rate,
            min_delay_seconds=cfg.late_arrival.min_delay_seconds,
            max_delay_seconds=cfg.late_arrival.max_delay_seconds,
            rng=rng,
        )

        # 3. Duplicates: repeat a fraction of events (same event_id).
        return inject_duplicates(events, cfg.duplicates.rate, rng)
