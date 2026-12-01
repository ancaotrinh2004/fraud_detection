"""Build the PSI reference profile from the offline gold feature table.

Run once (or whenever the training population is refreshed) to regenerate
``reference_profile.json``. It reads the gold feature table from PostgreSQL and, for
each monitored feature, computes histogram bin edges + the reference proportions:

* integer-valued features (e.g. ``total_orders_90d``) use natural per-value bins with
  a merged open-ended tail;
* continuous features (e.g. ``total_amount_90d``) use equal-frequency (decile) bins so
  each reference bin carries ~10% of the mass.

Credentials come from the standard ``POSTGRES_*`` env vars (never hard-coded).

Usage (local, via uv):
    kubectl port-forward -n data-platform svc/postgres 5432:5432 &
    POSTGRES_USER=... POSTGRES_PASSWORD=... POSTGRES_DB=fraud_warehouse \\
      uv run --group dev python scripts/build_reference_profile.py
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone

import numpy as np
import psycopg2

SOURCE_TABLE = "gold.feat_customer_total_orders_90d"
INTEGER_FEATURES = {"total_orders_90d": {"tail_from": 8}}
CONTINUOUS_FEATURES = {"total_amount_90d": {"n_bins": 10}}
OUTPUT_PATH = "reference_profile.json"


def _connect():
    """Open a PostgreSQL connection from POSTGRES_* env vars."""
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def _integer_bins(values: np.ndarray, tail_from: int) -> dict:
    """Per-value integer bins with everything >= ``tail_from`` merged into one tail."""
    edges = list(range(2, tail_from + 1))  # interior cut points 2..tail_from
    counts = np.bincount(np.digitize(values, edges), minlength=len(edges) + 1)
    proportions = counts / counts.sum()
    return {
        "bin_edges": [float(e) for e in edges],
        "expected_proportions": [round(float(p), 6) for p in proportions],
    }


def _continuous_bins(values: np.ndarray, n_bins: int) -> dict:
    """Equal-frequency (quantile) bins so each reference bin holds ~1/n_bins mass."""
    quantiles = np.linspace(0.0, 1.0, n_bins + 1)
    edges = np.quantile(values, quantiles)[1:-1]  # drop the outer -inf/+inf boundaries
    counts = np.bincount(np.digitize(values, edges), minlength=n_bins)
    proportions = counts / counts.sum()
    return {
        "bin_edges": [round(float(e), 2) for e in edges],
        "expected_proportions": [round(float(p), 6) for p in proportions],
    }


def main() -> None:
    """Compute the reference profile and write it to ``OUTPUT_PATH``."""
    cols = list(INTEGER_FEATURES) + list(CONTINUOUS_FEATURES)
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(cols)} FROM {SOURCE_TABLE}")
        rows = np.array(cur.fetchall(), dtype=float)

    features: dict[str, dict] = {}
    for i, (name, cfg) in enumerate(INTEGER_FEATURES.items()):
        features[name] = _integer_bins(rows[:, i], cfg["tail_from"])
    offset = len(INTEGER_FEATURES)
    for j, (name, cfg) in enumerate(CONTINUOUS_FEATURES.items()):
        features[name] = _continuous_bins(rows[:, offset + j], cfg["n_bins"])

    profile = {
        "source": SOURCE_TABLE,
        "n_reference": int(rows.shape[0]),
        "created": datetime.now(timezone.utc).isoformat(),
        "features": features,
    }
    with open(OUTPUT_PATH, "w") as fh:
        json.dump(profile, fh, indent=2)
    print(f"Wrote {OUTPUT_PATH} ({rows.shape[0]} reference rows, features={cols})")


if __name__ == "__main__":
    main()
