"""Data-quality reporting for generated datasets.

Computes the exact summaries needed to verify the injected problems:

- skew distribution (city / category percentages),
- ``approx_count_distinct`` by id (exact here, as a proxy),
- nulls in old partitions (schema evolution),
- duplicate rate before/after dedup,
- data drift: early-vs-late ``amount`` distribution shift,
- burst throughput, late-arrival rate (streaming).

Reports are returned as plain dicts and can be rendered to Markdown or saved to
JSON so they can be embedded next to a screenshot in ``docs/data_generator.md``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

_ID_COLUMNS = ["transaction_id", "customer_id", "product_id", "merchant_id", "device_id"]
_TOP_N_SKEW = 10


def _distinct_counts(frame: pd.DataFrame) -> dict[str, int]:
    """Return the number of distinct values for each present id column."""
    return {col: int(frame[col].nunique()) for col in _ID_COLUMNS if col in frame.columns}


def _skew_percentages(frame: pd.DataFrame, column: str) -> dict[str, float]:
    """Return the top-N value percentages for a skewed categorical column."""
    if column not in frame.columns:
        return {}
    counts = frame[column].value_counts(normalize=True).head(_TOP_N_SKEW) * 100.0
    return {str(k): round(float(v), 2) for k, v in counts.items()}


def _amount_drift(frame: pd.DataFrame) -> dict[str, Any]:
    """Compare the ``amount`` distribution of early vs late partitions.

    A large shift between the earliest and latest thirds of the history window is
    the observable proof that data drift was injected.

    Args:
        frame: The generated offline records as a DataFrame.

    Returns:
        Early/late mean & std of ``amount`` plus the percentage mean shift, or an
        empty dict when the required columns or enough partitions are missing.
    """
    if "amount" not in frame.columns or "event_date" not in frame.columns:
        return {}
    dates = sorted(frame["event_date"].unique())
    if len(dates) < 2:
        return {}
    third = max(1, len(dates) // 3)
    early = frame[frame["event_date"].isin(dates[:third])]["amount"]
    late = frame[frame["event_date"].isin(dates[-third:])]["amount"]
    early_mean = float(early.mean())
    late_mean = float(late.mean())
    return {
        "early_partitions_mean_amount": round(early_mean, 2),
        "late_partitions_mean_amount": round(late_mean, 2),
        "mean_amount_shift_pct": round((late_mean - early_mean) / early_mean * 100.0, 2)
        if early_mean
        else 0.0,
        "early_partitions_std_amount": round(float(early.std()), 2),
        "late_partitions_std_amount": round(float(late.std()), 2),
    }


def offline_report(records: list[dict[str, Any]], config: dict[str, Any]) -> dict[str, Any]:
    """Build the offline data-quality report.

    Args:
        records: The generated offline records (duplicates included).
        config: The effective offline configuration (for provenance).

    Returns:
        A nested report dict.
    """
    frame = pd.DataFrame(records)
    total_rows = len(frame)
    unique_rows = int(frame["transaction_id"].nunique())
    duplicate_rows = total_rows - unique_rows

    # Schema evolution: null fractions + partitions entirely missing a v2 column.
    v2_columns = list(config["schema_evolution"]["v2_added_columns"])
    evolution: dict[str, Any] = {}
    for col in v2_columns:
        if col not in frame.columns:
            evolution[col] = {"null_fraction_pct": 100.0, "partitions_missing": "all"}
            continue
        null_fraction = float(frame[col].isna().mean()) * 100.0
        by_partition = frame.groupby("event_date")[col].apply(lambda s: bool(s.isna().all()))
        evolution[col] = {
            "null_fraction_pct": round(null_fraction, 2),
            "partitions_missing": int(by_partition.sum()),
        }

    return {
        "kind": "offline",
        "volume": {
            "total_rows": total_rows,
            "unique_rows": unique_rows,
            "duplicate_rows": duplicate_rows,
            "duplicate_rate_pct": round(duplicate_rows / total_rows * 100.0, 3)
            if total_rows
            else 0.0,
            "partitions": int(frame["event_date"].nunique()),
        },
        "approx_count_distinct": _distinct_counts(frame),
        "skew": {
            "city_pct": _skew_percentages(frame, "city"),
            "merchant_category_pct": _skew_percentages(frame, "merchant_category"),
        },
        "schema_evolution": evolution,
        "drift": _amount_drift(frame),
        "config": config,
    }


def streaming_report(events: list[dict[str, Any]], config: dict[str, Any]) -> dict[str, Any]:
    """Build the streaming data-quality report.

    Args:
        events: The generated streaming events (duplicates included).
        config: The effective streaming configuration (for provenance).

    Returns:
        A nested report dict.
    """
    frame = pd.DataFrame(events)
    total_events = len(frame)
    unique_events = int(frame["event_id"].nunique())
    duplicate_events = total_events - unique_events
    late_events = int(frame["is_late"].sum()) if "is_late" in frame.columns else 0

    # Burst: observed throughput per 1-second bucket of ingest time.
    ingest = pd.to_datetime(frame["ingest_timestamp"])
    per_second = ingest.dt.floor("s").value_counts()
    throughput = {
        "base_rate_per_second": float(config["base_rate_per_second"]),
        "observed_peak_per_second": int(per_second.max()),
        "observed_median_per_second": float(per_second.median()),
    }

    return {
        "kind": "streaming",
        "volume": {
            "total_events": total_events,
            "unique_events": unique_events,
            "duplicate_events": duplicate_events,
            "duplicate_rate_pct": round(duplicate_events / total_events * 100.0, 3)
            if total_events
            else 0.0,
        },
        "late_arrivals": {
            "late_events": late_events,
            "late_rate_pct": round(late_events / total_events * 100.0, 3) if total_events else 0.0,
        },
        "burst": throughput,
        "approx_count_distinct": _distinct_counts(frame),
        "config": config,
    }


def render_markdown(report: dict[str, Any]) -> str:
    """Render a report dict as a compact Markdown block for docs embedding.

    Args:
        report: A report produced by :func:`offline_report` or
            :func:`streaming_report`.

    Returns:
        A Markdown string.
    """
    lines = [f"### Data quality report — {report['kind']}", ""]
    for section, payload in report.items():
        if section in {"kind", "config"}:
            continue
        lines.append(f"**{section}**")
        lines.append("")
        lines.append("```json")
        lines.append(json.dumps(payload, indent=2, default=str))
        lines.append("```")
        lines.append("")
    return "\n".join(lines)


def save_report(report: dict[str, Any], path: str | Path) -> Path:
    """Persist a report as pretty-printed JSON.

    Args:
        report: The report dict.
        path: Destination file path (parent dirs created if missing).

    Returns:
        The path written.
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return target
