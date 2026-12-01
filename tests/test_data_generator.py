"""Unit tests for the data generator.

These verify that each injected data-quality problem behaves as configured and
that the generators, sinks, config loader and quality report work end to end on
the small sample configuration.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from data_generator import config as config_module
from data_generator.config import DriftConfig, SinkConfig, load_config
from data_generator.offline_generator import OfflineGenerator
from data_generator.problems import (
    apply_late_arrivals,
    burst_gap_seconds,
    drift_ramp,
    drifted_lognormal_params,
    drifted_weights,
    inject_duplicates,
    normalise_weights,
    weighted_labels,
)
from data_generator.quality_report import offline_report, streaming_report
from data_generator.sinks import build_sink
from data_generator.streaming_generator import StreamingGenerator

SAMPLE_CONFIG_PATH = Path(config_module.__file__).parent / "configs" / "sample.yaml"


@pytest.fixture
def rng() -> np.random.Generator:
    """A seeded numpy generator for reproducible tests."""
    return np.random.default_rng(1234)


@pytest.fixture
def sample_config() -> config_module.GeneratorConfig:
    """The small sample configuration loaded from YAML."""
    return load_config(SAMPLE_CONFIG_PATH)


# --------------------------------------------------------------------------- #
# problems.py
# --------------------------------------------------------------------------- #
def test_normalise_weights_sums_to_one() -> None:
    labels, probs = normalise_weights({"a": 3, "b": 1})
    assert labels == ["a", "b"]
    assert probs.sum() == pytest.approx(1.0)
    assert probs[0] == pytest.approx(0.75)


@pytest.mark.parametrize("bad", [{}, {"a": 0, "b": 0}])
def test_normalise_weights_rejects_invalid(bad: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        normalise_weights(bad)


def test_weighted_labels_reflects_skew(rng: np.random.Generator) -> None:
    weights = {"dominant": 90, "rare": 10}
    draws = weighted_labels(rng, weights, size=5000)
    counts = pd.Series(draws).value_counts()
    assert counts.idxmax() == "dominant"
    assert counts["dominant"] > counts["rare"]


def test_inject_duplicates_adds_expected_count(rng: np.random.Generator) -> None:
    records = [{"id": i} for i in range(1000)]
    out = inject_duplicates(records, rate=0.02, rng=rng)
    assert len(out) == 1020
    # every original id must still be present
    assert {r["id"] for r in out} == set(range(1000))


def test_inject_duplicates_zero_rate_is_noop(rng: np.random.Generator) -> None:
    records = [{"id": i} for i in range(10)]
    assert inject_duplicates(records, rate=0.0, rng=rng) == records


def test_inject_duplicates_rejects_negative_rate(rng: np.random.Generator) -> None:
    with pytest.raises(ValueError):
        inject_duplicates([{"id": 1}], rate=-0.1, rng=rng)


def test_apply_late_arrivals_backdates_events(rng: np.random.Generator) -> None:
    base = datetime(2026, 1, 1, tzinfo=UTC)
    events = [{"event_timestamp": base, "is_late": False} for _ in range(1000)]
    n_late = apply_late_arrivals(
        events, rate=0.05, min_delay_seconds=30, max_delay_seconds=600, rng=rng
    )
    assert n_late == 50
    late = [e for e in events if e["is_late"]]
    assert len(late) == 50
    for event in late:
        assert event["event_timestamp"] < base
        assert base - event["event_timestamp"] <= timedelta(seconds=600)


def test_apply_late_arrivals_validates_range(rng: np.random.Generator) -> None:
    with pytest.raises(ValueError):
        apply_late_arrivals(
            [{"event_timestamp": datetime(2026, 1, 1, tzinfo=UTC)}],
            rate=0.5,
            min_delay_seconds=600,
            max_delay_seconds=30,
            rng=rng,
        )


def test_burst_gap_is_smaller_during_burst() -> None:
    in_burst = burst_gap_seconds(
        0,
        base_rate_per_second=100,
        every_n_events=1000,
        burst_multiplier=8,
        burst_length_events=200,
    )
    outside_burst = burst_gap_seconds(
        500,
        base_rate_per_second=100,
        every_n_events=1000,
        burst_multiplier=8,
        burst_length_events=200,
    )
    assert in_burst < outside_burst


# --------------------------------------------------------------------------- #
# data drift
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("day_index", "expected"),
    [
        (0, 0.0),  # before start_day
        (4, 0.0),  # last day before start
        (5, 0.0),  # exactly start_day -> ramp begins at 0
        (7, 0.5),  # halfway across the [5, 9] span
        (9, 1.0),  # final day -> full ramp
    ],
)
def test_drift_ramp_is_linear(day_index: int, expected: float) -> None:
    assert drift_ramp(day_index, start_day=5, total_days=10) == pytest.approx(expected)


def test_drift_ramp_degenerate_window_is_full() -> None:
    # start_day on/after the last day -> constant full drift from start_day.
    assert drift_ramp(9, start_day=9, total_days=10) == 1.0
    assert drift_ramp(9, start_day=20, total_days=10) == 0.0


def test_drifted_lognormal_params_scales_with_ramp() -> None:
    base = drifted_lognormal_params(3.0, 1.1, ramp=0.0, mean_shift=0.6, sigma_scale=1.25)
    assert base == (3.0, 1.1)  # ramp 0 -> untouched
    full = drifted_lognormal_params(3.0, 1.1, ramp=1.0, mean_shift=0.6, sigma_scale=1.25)
    assert full[0] == pytest.approx(3.6)
    assert full[1] == pytest.approx(1.375)
    half = drifted_lognormal_params(3.0, 1.1, ramp=0.5, mean_shift=0.6, sigma_scale=1.25)
    assert half[0] == pytest.approx(3.3)


def test_drifted_weights_boosts_only_when_active() -> None:
    weights = {"a": 10, "b": 5}
    # inactive: disabled category / zero boost / zero ramp are all no-ops.
    assert drifted_weights(weights, "", boost=30, ramp=1.0) is weights
    assert drifted_weights(weights, "a", boost=0.0, ramp=1.0) is weights
    assert drifted_weights(weights, "a", boost=30, ramp=0.0) is weights
    # active: the category gains boost * ramp without mutating the input.
    out = drifted_weights(weights, "a", boost=30, ramp=0.5)
    assert out["a"] == pytest.approx(25.0)
    assert weights["a"] == 10


def test_config_loads_drift_block(sample_config: config_module.GeneratorConfig) -> None:
    drift = sample_config.offline.drift
    assert drift.enabled is True
    assert drift.start_day == 5
    assert drift.drift_category == "food_delivery"


def test_offline_config_drift_defaults_disabled() -> None:
    assert DriftConfig().enabled is False
    assert config_module._build_drift(None) == DriftConfig()


def test_offline_generator_injects_amount_drift(
    sample_config: config_module.GeneratorConfig,
) -> None:
    records = OfflineGenerator(sample_config.offline).generate()
    frame = pd.DataFrame(records)
    dates = sorted(frame["event_date"].unique())
    early = frame[frame["event_date"].isin(dates[:3])]["amount"].mean()
    late = frame[frame["event_date"].isin(dates[-3:])]["amount"].mean()
    # late partitions must be materially larger once drift has ramped up.
    assert late > early * 1.3
    report = offline_report(records, config_module.as_dict(sample_config.offline))
    assert report["drift"]["mean_amount_shift_pct"] > 20.0


# --------------------------------------------------------------------------- #
# generators
# --------------------------------------------------------------------------- #
def test_offline_generator_schema_evolution(
    sample_config: config_module.GeneratorConfig,
) -> None:
    records = OfflineGenerator(sample_config.offline).generate()
    frame = pd.DataFrame(records)
    evolution_day = sample_config.offline.schema_evolution.evolution_day

    # v2 columns must be entirely null in the first `evolution_day` partitions.
    dates = sorted(frame["event_date"].unique())
    old_dates, new_dates = dates[:evolution_day], dates[evolution_day:]
    for col in sample_config.offline.schema_evolution.v2_added_columns:
        assert frame[frame["event_date"].isin(old_dates)][col].isna().all()
        assert frame[frame["event_date"].isin(new_dates)][col].notna().all()


def test_offline_generator_duplicate_rate(
    sample_config: config_module.GeneratorConfig,
) -> None:
    records = OfflineGenerator(sample_config.offline).generate()
    frame = pd.DataFrame(records)
    duplicate_rate = 1 - frame["transaction_id"].nunique() / len(frame)
    assert duplicate_rate == pytest.approx(0.02, abs=0.005)


def test_offline_generator_high_cardinality(
    sample_config: config_module.GeneratorConfig,
) -> None:
    records = OfflineGenerator(sample_config.offline).generate()
    frame = pd.DataFrame(records)
    # device_id is unique per row -> equals the unique row count.
    assert frame["device_id"].nunique() == frame["transaction_id"].nunique()


def test_streaming_generator_problems(
    sample_config: config_module.GeneratorConfig,
) -> None:
    events = StreamingGenerator(sample_config.streaming).generate()
    frame = pd.DataFrame(events)
    duplicate_rate = 1 - frame["event_id"].nunique() / len(frame)
    late_rate = frame["is_late"].mean()
    assert duplicate_rate == pytest.approx(0.015, abs=0.005)
    assert late_rate == pytest.approx(0.05, abs=0.01)
    # late events are backdated relative to ingest time.
    late = frame[frame["is_late"]]
    assert (
        pd.to_datetime(late["event_timestamp"]) < pd.to_datetime(late["ingest_timestamp"])
    ).all()


# --------------------------------------------------------------------------- #
# sinks + reports
# --------------------------------------------------------------------------- #
def test_local_sink_roundtrip(sample_config: config_module.GeneratorConfig, tmp_path: Path) -> None:
    records = OfflineGenerator(sample_config.offline).generate()
    sink_config = SinkConfig(kind="local", options={"base_path": str(tmp_path / "offline")})
    with build_sink(sink_config) as sink:
        result = sink.write_offline(records, partition_key="event_date")

    assert result.record_count == len(records)
    written = pd.read_parquet(tmp_path / "offline")
    assert len(written) == len(records)


def test_build_sink_rejects_unknown_kind() -> None:
    with pytest.raises(ValueError, match="unknown sink kind"):
        build_sink(SinkConfig(kind="carrier_pigeon", options={}))


def test_offline_report_captures_problems(
    sample_config: config_module.GeneratorConfig,
) -> None:
    records = OfflineGenerator(sample_config.offline).generate()
    report = offline_report(records, config_module.as_dict(sample_config.offline))
    assert report["volume"]["duplicate_rate_pct"] == pytest.approx(2.0, abs=0.5)
    assert report["approx_count_distinct"]["customer_id"] > 1
    # the most common city should dominate (skew).
    top_city_pct = max(report["skew"]["city_pct"].values())
    assert top_city_pct > 25.0
    # old partitions are missing v2 columns.
    assert report["schema_evolution"]["device_type"]["partitions_missing"] >= 1


def test_streaming_report_captures_problems(
    sample_config: config_module.GeneratorConfig,
) -> None:
    events = StreamingGenerator(sample_config.streaming).generate()
    report = streaming_report(events, config_module.as_dict(sample_config.streaming))
    assert report["late_arrivals"]["late_rate_pct"] == pytest.approx(5.0, abs=1.0)
    assert report["burst"]["observed_peak_per_second"] >= report["burst"]["base_rate_per_second"]
