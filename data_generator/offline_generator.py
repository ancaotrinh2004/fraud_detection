"""Offline (batch) transaction generator.

Produces a historical transaction dataset for Bronze ingestion, deliberately
injecting the four offline data-quality problems:

1. **Skew** — city and merchant-category follow heavily weighted distributions.
2. **High cardinality** — large customer/product/merchant id spaces plus a
   unique ``device_id`` per row.
3. **Schema evolution** — partitions before ``evolution_day`` use schema v1;
   later partitions add v2 columns, so old partitions contain nulls for them.
4. **Duplicates** — a configurable fraction of exact-duplicate rows.

It also optionally injects **data drift**: when enabled in the
config, the ``amount`` distribution and one merchant category drift gradually
across later partitions, so the population shifts over time — the drift the
online PSI monitor is meant to detect.

Records are produced day-by-day (one partition per day) to bound memory, then
handed to a configured :class:`~data_generator.sinks.base.Sink`.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone  # noqa: UP017 (image py3.10; no datetime.UTC)
from typing import Any

import numpy as np

from data_generator.config import OfflineConfig
from data_generator.problems import (
    drift_ramp,
    drifted_lognormal_params,
    drifted_weights,
    inject_duplicates,
    weighted_labels,
)

_DEVICE_TYPES = ["android", "ios", "web", "pos_terminal"]
_APP_VERSIONS = ["3.1.0", "3.2.1", "3.3.0", "4.0.0"]
_CHANNELS = ["mobile_app", "web", "in_store", "partner"]

# Baseline lognormal parameters for `amount` (undrifted). Data drift
# shifts these per partition once the drift window starts.
_AMOUNT_LOG_MEAN = 3.0
_AMOUNT_LOG_SIGMA = 1.1


class OfflineGenerator:
    """Generate a historical transaction dataset from an :class:`OfflineConfig`."""

    def __init__(self, config: OfflineConfig) -> None:
        """Initialise the generator.

        Args:
            config: Offline generator configuration.
        """
        self._config = config
        self._rng = np.random.default_rng(config.seed)

    def _generate_day(self, day_index: int, day_date: datetime) -> list[dict[str, Any]]:
        """Generate one day's transactions (a single partition).

        Args:
            day_index: Zero-based day offset from the start of the window.
            day_date: Midnight UTC of the day being generated.

        Returns:
            The list of transaction records for that day.
        """
        cfg = self._config
        n = cfg.transactions_per_day
        rng = self._rng
        hc = cfg.high_cardinality

        # Data drift: once the drift window starts, later partitions
        # draw `amount` from a shifted lognormal and see a boosted category.
        drift = cfg.drift
        ramp = (
            drift_ramp(day_index, drift.start_day, cfg.days_history)
            if drift.enabled
            else 0.0
        )
        amount_mean, amount_sigma = drifted_lognormal_params(
            _AMOUNT_LOG_MEAN,
            _AMOUNT_LOG_SIGMA,
            ramp,
            drift.amount_mean_shift,
            drift.amount_sigma_scale,
        )
        category_weights = drifted_weights(
            cfg.skew.category_weights, drift.drift_category, drift.category_weight_boost, ramp
        )

        customer_ids = rng.integers(0, hc.n_customers, size=n)
        product_ids = rng.integers(0, hc.n_products, size=n)
        merchant_ids = rng.integers(0, hc.n_merchants, size=n)
        cities = weighted_labels(rng, cfg.skew.city_weights, n)
        categories = weighted_labels(rng, category_weights, n)
        amounts = np.round(rng.lognormal(mean=amount_mean, sigma=amount_sigma, size=n), 2)
        currencies = rng.choice(cfg.currencies, size=n)
        payment_methods = rng.choice(cfg.payment_methods, size=n)
        seconds_offsets = rng.integers(0, 24 * 3600, size=n)

        # Schema evolution: v2 columns only exist from evolution_day onward.
        is_v2 = day_index >= cfg.schema_evolution.evolution_day
        if is_v2:
            device_types = rng.choice(_DEVICE_TYPES, size=n)
            app_versions = rng.choice(_APP_VERSIONS, size=n)
            channels = rng.choice(_CHANNELS, size=n)

        records: list[dict[str, Any]] = []
        for i in range(n):
            event_ts = day_date + timedelta(seconds=int(seconds_offsets[i]))
            record: dict[str, Any] = {
                "transaction_id": uuid.uuid4().hex,
                "customer_id": f"CUST_{int(customer_ids[i])}",
                "product_id": f"PROD_{int(product_ids[i])}",
                "merchant_id": f"MERCH_{int(merchant_ids[i])}",
                "merchant_category": str(categories[i]),
                "city": str(cities[i]),
                "amount": float(amounts[i]),
                "currency": str(currencies[i]),
                "payment_method": str(payment_methods[i]),
                "event_timestamp": event_ts,
                "event_date": day_date.date().isoformat(),
            }
            if hc.emit_unique_device_id:
                record["device_id"] = uuid.uuid4().hex
            if is_v2:
                record["device_type"] = str(device_types[i])
                record["app_version"] = str(app_versions[i])
                record["channel"] = str(channels[i])
            records.append(record)
        return records

    def generate(self) -> list[dict[str, Any]]:
        """Generate the full history with duplicates injected.

        Returns:
            All transaction records across the configured history window, with
            duplicate rows added according to the configured rate.
        """
        cfg = self._config
        start_date = datetime.now(timezone.utc).replace(  # noqa: UP017
            hour=0, minute=0, second=0, microsecond=0
        ) - timedelta(days=cfg.days_history - 1)

        records: list[dict[str, Any]] = []
        for day_index in range(cfg.days_history):
            day_date = start_date + timedelta(days=day_index)
            records.extend(self._generate_day(day_index, day_date))

        return inject_duplicates(records, cfg.duplicates.rate, self._rng)
