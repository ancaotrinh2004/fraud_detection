"""Reusable primitives that inject data-quality problems.

Each function here implements one data-quality problem in isolation so it can be unit
tested and reused by both the offline and streaming generators:

- :func:`weighted_labels` — categorical skew.
- :func:`inject_duplicates` — duplicate rows/events.
- :func:`apply_late_arrivals` — out-of-order / late events.
- :func:`burst_gap_seconds` — traffic bursts.
- :func:`drift_ramp` / :func:`drifted_lognormal_params` / :func:`drifted_weights`
  — gradual data drift across the history window.

All randomness flows through an explicit :class:`numpy.random.Generator` so runs
are reproducible from the configured seed.
"""

from __future__ import annotations

import copy
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

import numpy as np


def normalise_weights(weights: dict[str, float]) -> tuple[list[str], np.ndarray]:
    """Split a label→weight mapping into labels and a normalised probability array.

    Args:
        weights: Mapping of label to a non-negative relative weight.

    Returns:
        A ``(labels, probabilities)`` tuple where ``probabilities`` sums to 1.

    Raises:
        ValueError: If no weights are given or their sum is not positive.
    """
    if not weights:
        raise ValueError("weights must not be empty")
    labels = list(weights.keys())
    values = np.asarray([weights[label] for label in labels], dtype=float)
    total = values.sum()
    if total <= 0:
        raise ValueError("weights must sum to a positive value")
    return labels, values / total


def weighted_labels(rng: np.random.Generator, weights: dict[str, float], size: int) -> np.ndarray:
    """Draw ``size`` labels according to skewed categorical weights.

    Args:
        rng: Reproducible random generator.
        weights: Label→relative-weight mapping (need not sum to 1).
        size: Number of samples to draw.

    Returns:
        An array of chosen label strings of length ``size``.
    """
    labels, probabilities = normalise_weights(weights)
    return rng.choice(labels, size=size, p=probabilities)


def inject_duplicates(
    records: list[dict[str, Any]], rate: float, rng: np.random.Generator
) -> list[dict[str, Any]]:
    """Append exact-duplicate copies of randomly selected records.

    The duplicates are deep copies inserted at random positions, so downstream
    dedup logic must key on business columns rather than row order.

    Args:
        records: The base records (not mutated).
        rate: Fraction of extra duplicate records to add, e.g. ``0.02`` for +2%.
        rng: Reproducible random generator.

    Returns:
        A new list containing the originals plus ``round(len*rate)`` duplicates,
        shuffled.

    Raises:
        ValueError: If ``rate`` is negative.
    """
    if rate < 0:
        raise ValueError("duplicate rate must be non-negative")
    if not records or rate == 0:
        return list(records)

    n_dupes = round(len(records) * rate)
    if n_dupes == 0:
        return list(records)

    dup_indices = rng.integers(0, len(records), size=n_dupes)
    duplicates = [copy.deepcopy(records[i]) for i in dup_indices]
    combined = list(records) + duplicates
    order = rng.permutation(len(combined))
    return [combined[i] for i in order]


def apply_late_arrivals(
    events: list[dict[str, Any]],
    rate: float,
    min_delay_seconds: int,
    max_delay_seconds: int,
    rng: np.random.Generator,
    timestamp_key: str = "event_timestamp",
) -> int:
    """Push a fraction of event timestamps into the past.

    Emission order is preserved while the event-time of selected events is moved
    backwards, producing out-of-order / late data relative to processing time.

    Args:
        events: Event dicts, mutated in place.
        rate: Fraction of events to delay, e.g. ``0.05``.
        min_delay_seconds: Minimum lateness applied.
        max_delay_seconds: Maximum lateness applied.
        rng: Reproducible random generator.
        timestamp_key: Dict key holding a :class:`datetime.datetime`.

    Returns:
        The number of events that were made late.

    Raises:
        ValueError: If ``rate`` is outside ``[0, 1]`` or the delay range is invalid.
    """
    if not 0 <= rate <= 1:
        raise ValueError("late-arrival rate must be within [0, 1]")
    if min_delay_seconds > max_delay_seconds:
        raise ValueError("min_delay_seconds must be <= max_delay_seconds")
    if not events or rate == 0:
        return 0

    n_late = round(len(events) * rate)
    if n_late == 0:
        return 0

    late_indices = rng.choice(len(events), size=n_late, replace=False)
    delays = rng.integers(min_delay_seconds, max_delay_seconds + 1, size=n_late)
    for idx, delay in zip(late_indices, delays, strict=True):
        event = events[int(idx)]
        event[timestamp_key] = event[timestamp_key] - timedelta(seconds=int(delay))
        event["is_late"] = True
    return int(n_late)


def burst_gap_seconds(
    event_index: int,
    base_rate_per_second: float,
    every_n_events: int,
    burst_multiplier: float,
    burst_length_events: int,
) -> float:
    """Return the inter-arrival gap (seconds) for one event, with bursts.

    Outside a burst the gap is ``1 / base_rate``. Inside a burst window the rate
    is multiplied by ``burst_multiplier`` (smaller gap = higher throughput).

    Args:
        event_index: Zero-based index of the event in the stream.
        base_rate_per_second: Baseline events per second.
        every_n_events: A burst starts at each multiple of this many events.
        burst_multiplier: Rate multiplier while bursting.
        burst_length_events: How many events each burst lasts.

    Returns:
        The gap in seconds before this event.
    """
    position_in_cycle = event_index % max(every_n_events, 1)
    in_burst = position_in_cycle < burst_length_events
    rate = base_rate_per_second * (burst_multiplier if in_burst else 1.0)
    rate = max(rate, 1e-9)
    return 1.0 / rate


def cumulative_event_times(
    start: datetime,
    count: int,
    base_rate_per_second: float,
    every_n_events: int,
    burst_multiplier: float,
    burst_length_events: int,
) -> list[datetime]:
    """Compute wall-clock emission timestamps for a bursty stream.

    Args:
        start: Timestamp of the first event.
        count: Number of events.
        base_rate_per_second: Baseline events per second.
        every_n_events: A burst starts at each multiple of this many events.
        burst_multiplier: Rate multiplier while bursting.
        burst_length_events: How many events each burst lasts.

    Returns:
        A list of ``count`` monotonically non-decreasing timestamps.
    """
    times: list[datetime] = []
    current = start
    for i in range(count):
        gap = burst_gap_seconds(
            i, base_rate_per_second, every_n_events, burst_multiplier, burst_length_events
        )
        current = current + timedelta(seconds=gap)
        times.append(current)
    return times


def drift_ramp(day_index: int, start_day: int, total_days: int) -> float:
    """Linear drift intensity in ``[0, 1]`` for a partition.

    Returns 0 for partitions before ``start_day`` and ramps linearly to 1.0 on
    the final day (``total_days - 1``). Degenerate windows where drift starts on
    or after the last day return a constant 1.0 from ``start_day`` onward.

    Args:
        day_index: Zero-based day offset from the start of the window.
        start_day: First day (inclusive) on which drift begins.
        total_days: Length of the full history window in days.

    Returns:
        The drift intensity to apply to this partition.
    """
    if day_index < start_day:
        return 0.0
    span = (total_days - 1) - start_day
    if span <= 0:
        return 1.0
    return min(1.0, (day_index - start_day) / span)


def drifted_lognormal_params(
    base_mean: float,
    base_sigma: float,
    ramp: float,
    mean_shift: float,
    sigma_scale: float,
) -> tuple[float, float]:
    """Shift a lognormal ``(mean, sigma)`` by the current drift ramp.

    Args:
        base_mean: Undrifted lognormal ``mean`` parameter.
        base_sigma: Undrifted lognormal ``sigma`` parameter.
        ramp: Drift intensity in ``[0, 1]`` (see :func:`drift_ramp`).
        mean_shift: Additive shift to ``mean`` at full ramp.
        sigma_scale: Multiplicative scale on ``sigma`` at full ramp.

    Returns:
        The ``(mean, sigma)`` to draw ``amount`` from for this partition.
    """
    mean = base_mean + mean_shift * ramp
    sigma = base_sigma * (1.0 + (sigma_scale - 1.0) * ramp)
    return mean, sigma


def drifted_weights(
    weights: dict[str, float],
    drift_category: str,
    boost: float,
    ramp: float,
) -> dict[str, float]:
    """Grow one category's relative weight by the drift ramp.

    The mapping is returned unchanged when categorical drift is inactive (no
    category configured, zero boost, or zero ramp), so callers can pass it
    straight into :func:`weighted_labels`.

    Args:
        weights: Base label→relative-weight mapping.
        drift_category: Label whose weight grows over time (``""`` disables it).
        boost: Extra relative weight added at full ramp.
        ramp: Drift intensity in ``[0, 1]`` (see :func:`drift_ramp`).

    Returns:
        A (possibly new) weight mapping with the drifted category boosted.
    """
    if not drift_category or boost == 0.0 or ramp == 0.0:
        return weights
    drifted = dict(weights)
    drifted[drift_category] = drifted.get(drift_category, 0.0) + boost * ramp
    return drifted


def approx_distinct(values: Sequence[Any]) -> int:
    """Exact count of distinct values (proxy for Spark ``approx_count_distinct``).

    Args:
        values: Any sequence of hashable values.

    Returns:
        The number of distinct values.
    """
    return len(set(values))
