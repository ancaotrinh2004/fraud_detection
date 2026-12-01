"""Configuration model for the data generator.

The generator is fully driven by a YAML configuration file. This module
defines typed dataclasses for every knob and a loader that validates the YAML into those dataclasses, so the
rest of the package never touches raw dictionaries.

Example (see ``data_generator/configs/default.yaml``)::

    offline:
      n_customers: 120000
      n_products: 45000
      days_history: 180
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class SkewConfig:
    """Controls categorical skew.

    Weights are relative; they are normalised at generation time. The first
    entries deliberately dominate so the distribution is heavily skewed.
    """

    city_weights: dict[str, float]
    category_weights: dict[str, float]


@dataclass(frozen=True)
class HighCardinalityConfig:
    """Controls high-cardinality dimensions."""

    n_customers: int
    n_products: int
    n_merchants: int
    # When True, every record also gets a unique device/session id to push
    # cardinality even higher than the customer/product spaces.
    emit_unique_device_id: bool = True


@dataclass(frozen=True)
class SchemaEvolutionConfig:
    """Controls schema evolution across partitions.

    Records with ``event_timestamp`` strictly before ``evolution_day`` (counted
    from the start of the history window) use schema v1; on/after it use schema
    v2, which adds the columns in ``v2_added_columns``. Old partitions therefore
    contain nulls for the new columns.
    """

    evolution_day: int
    v2_added_columns: list[str]


@dataclass(frozen=True)
class DuplicateConfig:
    """Controls duplicate injection."""

    rate: float  # fraction of extra duplicate rows/events, e.g. 0.02 = +2%


@dataclass(frozen=True)
class DriftConfig:
    """Controls gradual data drift across the history window.

    When ``enabled``, feature distributions shift progressively for partitions
    on/after ``start_day``. The shift ramps linearly from 0 at ``start_day`` to
    its full magnitude on the final day, so recent partitions become
    statistically different from older ones — exactly the population drift the
    online PSI monitor is meant to detect. Fully config-driven.

    Two independent drifts are supported:

    - **Amount drift** — the lognormal ``mean`` of ``amount`` gains
      ``amount_mean_shift`` and its ``sigma`` is scaled by ``amount_sigma_scale``
      at full ramp (inflating transaction amounts and widening their spread).
    - **Categorical drift** — ``drift_category`` gains ``category_weight_boost``
      relative weight at full ramp (its share of activity grows over time).
    """

    enabled: bool = False
    start_day: int = 0
    amount_mean_shift: float = 0.0
    amount_sigma_scale: float = 1.0
    drift_category: str = ""
    category_weight_boost: float = 0.0


@dataclass(frozen=True)
class BurstConfig:
    """Controls traffic bursts in the streaming generator."""

    every_n_events: int
    burst_multiplier: float
    burst_length_events: int


@dataclass(frozen=True)
class LateArrivalConfig:
    """Controls out-of-order/late events.

    A ``rate`` fraction of events get their ``event_timestamp`` pushed back by a
    random delay in ``[min_delay_seconds, max_delay_seconds]`` while keeping the
    emission order, simulating events that arrive late relative to their event
    time.
    """

    rate: float
    min_delay_seconds: int
    max_delay_seconds: int


@dataclass(frozen=True)
class SinkConfig:
    """Where generated data is written (Strategy selected by ``kind``).

    ``kind`` is one of ``local``, ``minio`` (offline external store), or
    ``kafka`` (streaming). ``options`` carries sink-specific settings; secrets
    are referenced by env-var name, never inlined.
    """

    kind: str
    options: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OfflineConfig:
    """Full configuration for the offline (batch) generator."""

    seed: int
    days_history: int
    transactions_per_day: int
    currencies: list[str]
    payment_methods: list[str]
    skew: SkewConfig
    high_cardinality: HighCardinalityConfig
    schema_evolution: SchemaEvolutionConfig
    duplicates: DuplicateConfig
    sink: SinkConfig
    drift: DriftConfig = field(default_factory=DriftConfig)

    @property
    def n_customers(self) -> int:
        """Number of distinct customers (high-cardinality dimension)."""
        return self.high_cardinality.n_customers

    @property
    def n_products(self) -> int:
        """Number of distinct products (high-cardinality dimension)."""
        return self.high_cardinality.n_products


@dataclass(frozen=True)
class StreamingConfig:
    """Full configuration for the streaming generator."""

    seed: int
    n_events: int
    base_rate_per_second: float
    high_cardinality: HighCardinalityConfig
    currencies: list[str]
    payment_methods: list[str]
    burst: BurstConfig
    late_arrival: LateArrivalConfig
    duplicates: DuplicateConfig
    sink: SinkConfig


@dataclass(frozen=True)
class GeneratorConfig:
    """Top-level configuration bundling both generators."""

    offline: OfflineConfig
    streaming: StreamingConfig


def _build_sink(raw: dict[str, Any]) -> SinkConfig:
    """Build a :class:`SinkConfig` from a raw mapping."""
    return SinkConfig(kind=raw["kind"], options=dict(raw.get("options", {})))


def _build_high_cardinality(raw: dict[str, Any]) -> HighCardinalityConfig:
    """Build a :class:`HighCardinalityConfig` from a raw mapping."""
    return HighCardinalityConfig(
        n_customers=int(raw["n_customers"]),
        n_products=int(raw["n_products"]),
        n_merchants=int(raw["n_merchants"]),
        emit_unique_device_id=bool(raw.get("emit_unique_device_id", True)),
    )


def _build_drift(raw: dict[str, Any] | None) -> DriftConfig:
    """Build a :class:`DriftConfig` from a raw mapping (absent = disabled)."""
    if not raw:
        return DriftConfig()
    return DriftConfig(
        enabled=bool(raw.get("enabled", False)),
        start_day=int(raw.get("start_day", 0)),
        amount_mean_shift=float(raw.get("amount_mean_shift", 0.0)),
        amount_sigma_scale=float(raw.get("amount_sigma_scale", 1.0)),
        drift_category=str(raw.get("drift_category", "")),
        category_weight_boost=float(raw.get("category_weight_boost", 0.0)),
    )


def _build_offline(raw: dict[str, Any]) -> OfflineConfig:
    """Build an :class:`OfflineConfig` from a raw mapping."""
    skew = raw["skew"]
    evo = raw["schema_evolution"]
    return OfflineConfig(
        seed=int(raw["seed"]),
        days_history=int(raw["days_history"]),
        transactions_per_day=int(raw["transactions_per_day"]),
        currencies=list(raw["currencies"]),
        payment_methods=list(raw["payment_methods"]),
        skew=SkewConfig(
            city_weights=dict(skew["city_weights"]),
            category_weights=dict(skew["category_weights"]),
        ),
        high_cardinality=_build_high_cardinality(raw["high_cardinality"]),
        schema_evolution=SchemaEvolutionConfig(
            evolution_day=int(evo["evolution_day"]),
            v2_added_columns=list(evo["v2_added_columns"]),
        ),
        duplicates=DuplicateConfig(rate=float(raw["duplicates"]["rate"])),
        sink=_build_sink(raw["sink"]),
        drift=_build_drift(raw.get("drift")),
    )


def _build_streaming(raw: dict[str, Any]) -> StreamingConfig:
    """Build a :class:`StreamingConfig` from a raw mapping."""
    burst = raw["burst"]
    late = raw["late_arrival"]
    return StreamingConfig(
        seed=int(raw["seed"]),
        n_events=int(raw["n_events"]),
        base_rate_per_second=float(raw["base_rate_per_second"]),
        high_cardinality=_build_high_cardinality(raw["high_cardinality"]),
        currencies=list(raw["currencies"]),
        payment_methods=list(raw["payment_methods"]),
        burst=BurstConfig(
            every_n_events=int(burst["every_n_events"]),
            burst_multiplier=float(burst["burst_multiplier"]),
            burst_length_events=int(burst["burst_length_events"]),
        ),
        late_arrival=LateArrivalConfig(
            rate=float(late["rate"]),
            min_delay_seconds=int(late["min_delay_seconds"]),
            max_delay_seconds=int(late["max_delay_seconds"]),
        ),
        duplicates=DuplicateConfig(rate=float(raw["duplicates"]["rate"])),
        sink=_build_sink(raw["sink"]),
    )


def load_config(path: str | Path) -> GeneratorConfig:
    """Load and validate a generator configuration from a YAML file.

    Args:
        path: Path to the YAML configuration file.

    Returns:
        A fully-typed :class:`GeneratorConfig`.

    Raises:
        FileNotFoundError: If ``path`` does not exist.
        KeyError: If a required configuration key is missing.
    """
    text = Path(path).read_text(encoding="utf-8")
    raw: dict[str, Any] = yaml.safe_load(text)
    return GeneratorConfig(
        offline=_build_offline(raw["offline"]),
        streaming=_build_streaming(raw["streaming"]),
    )


def as_dict(config: Any) -> dict[str, Any]:
    """Recursively convert a config dataclass back into a plain dict.

    Useful for embedding the effective configuration into quality reports.

    Args:
        config: Any dataclass instance from this module.

    Returns:
        A nested ``dict`` representation.
    """
    if dataclasses.is_dataclass(config) and not isinstance(config, type):
        return {f.name: as_dict(getattr(config, f.name)) for f in dataclasses.fields(config)}
    if isinstance(config, dict):
        return {k: as_dict(v) for k, v in config.items()}
    if isinstance(config, list):
        return [as_dict(v) for v in config]
    return config
