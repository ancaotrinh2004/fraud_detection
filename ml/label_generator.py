"""Synthetic fraud-label generator.

The generated transaction dataset carries no ground-truth fraud flag, so this
module produces the **label table** that supervised training joins against:
``gold.customer_fraud_labels`` with the two columns
``customer_id`` (id) and ``label`` (0 = legitimate, 1 = fraud).

Labels are **config-driven and seeded** (reproducible). To make the label
learnable from the offline features (so the notebook shows a real signal
rather than noise), the fraud probability is a *noisy logistic function* of a
customer's 90-day behaviour: higher order velocity and higher spend raise the
fraud probability. This is a deliberately synthetic ground truth — documented as
such — not a real fraud oracle.

    logit_i = b0 + w_orders * z(total_orders_90d)_i
                 + w_amount * z(total_amount_90d)_i
                 + noise_i                     (noise ~ N(0, noise_std))
    p_i     = sigmoid(logit_i)
    label_i ~ Bernoulli(p_i)

The intercept ``b0`` is calibrated by bisection so the realised positive rate
matches ``LabelConfig.base_rate``. Everything is driven by :class:`LabelConfig`
so re-running with a different config (or seed) reshapes the labels — this is the
configuration-driven design.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

#: Source feature table the labels are derived from / joined to.
FEATURE_TABLE = "gold.feat_customer_total_orders_90d"
#: Destination label table (2 columns id + label).
LABEL_TABLE = "gold.customer_fraud_labels"


@dataclass(frozen=True)
class LabelConfig:
    """Configuration for the synthetic fraud-label generator.

    Attributes:
        seed: RNG seed for reproducibility.
        base_rate: Target fraction of fraud labels (e.g. 0.08 = 8%).
        w_orders: Weight on standardized ``total_orders_90d`` in the logit.
        w_amount: Weight on standardized ``total_amount_90d`` in the logit.
        noise_std: Std-dev of the Gaussian logit noise (controls separability;
            higher = harder / lower AUC).
        reference_date: Point-in-time date stamped on every label row; the
            notebook uses it as the ``event_timestamp`` for the Feast
            point-in-time join.
    """

    seed: int = 42
    base_rate: float = 0.08
    w_orders: float = 0.9
    w_amount: float = 1.1
    noise_std: float = 1.0
    reference_date: str = "2026-07-05"


def _engine():
    """Build a SQLAlchemy engine for the gold warehouse from the environment."""
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "fraud_warehouse")
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASSWORD"]
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")


def _zscore(series: pd.Series) -> np.ndarray:
    """Standardize a series to zero mean / unit variance (guards zero variance)."""
    values = series.to_numpy(dtype=float)
    std = values.std()
    if std == 0.0:
        return np.zeros_like(values)
    return (values - values.mean()) / std


def _sigmoid(x: np.ndarray) -> np.ndarray:
    """Numerically stable logistic sigmoid."""
    return 1.0 / (1.0 + np.exp(-x))


def _calibrate_intercept(score: np.ndarray, base_rate: float) -> float:
    """Find ``b0`` so ``mean(sigmoid(b0 + score)) ≈ base_rate`` via bisection."""
    lo, hi = -20.0, 20.0
    for _ in range(60):
        mid = (lo + hi) / 2.0
        if _sigmoid(mid + score).mean() > base_rate:
            hi = mid
        else:
            lo = mid
    return (lo + hi) / 2.0


def build_labels(features: pd.DataFrame, config: LabelConfig) -> pd.DataFrame:
    """Compute the label table from the per-customer 90-day features.

    Args:
        features: Frame with ``customer_id``, ``total_orders_90d``,
            ``total_amount_90d``.
        config: Label generation configuration.

    Returns:
        Frame with ``customer_id``, ``label`` (int 0/1), ``event_timestamp``,
        ``created``.
    """
    rng = np.random.default_rng(config.seed)
    z_orders = _zscore(features["total_orders_90d"])
    z_amount = _zscore(features["total_amount_90d"])
    noise = rng.normal(0.0, config.noise_std, size=len(features))
    score = config.w_orders * z_orders + config.w_amount * z_amount + noise
    b0 = _calibrate_intercept(score, config.base_rate)
    probs = _sigmoid(b0 + score)
    labels = (rng.random(len(features)) < probs).astype(int)

    ref_ts = pd.Timestamp(config.reference_date)
    now = datetime.now(timezone.utc).replace(tzinfo=None)  # noqa: UP017
    return pd.DataFrame(
        {
            "customer_id": features["customer_id"].to_numpy(),
            "label": labels,
            "event_timestamp": ref_ts,
            "created": now,
        }
    )


def main() -> None:
    """Read features, generate labels, and (over)write the label table."""
    config = LabelConfig()
    engine = _engine()
    with engine.connect() as conn:
        features = pd.read_sql(
            text(
                f"select customer_id, total_orders_90d, total_amount_90d "
                f"from {FEATURE_TABLE}"
            ),
            conn,
        )

    labels = build_labels(features, config)

    schema, table = LABEL_TABLE.split(".", 1)
    labels.to_sql(table, engine, schema=schema, if_exists="replace", index=False)
    with engine.begin() as conn:
        conn.execute(
            text(
                f"create index if not exists ix_{table}_customer "
                f"on {LABEL_TABLE} (customer_id)"
            )
        )

    fraud = int(labels["label"].sum())
    total = len(labels)
    print(
        f"[label-generator] wrote {total} rows to {LABEL_TABLE} — "
        f"fraud={fraud} ({fraud / total:.2%}), config={config}"
    )


if __name__ == "__main__":
    main()
