"""Data-drift monitor step.

Pulls the current feature distribution from the OFFLINE feature store
(``gold.feat_customer_total_orders_90d`` in Postgres), scores it against the baked
reference profile with the **Population Stability Index (PSI)**, and pushes the drift
gauges to the Prometheus **Pushgateway** so they surface in Grafana. There is no ground
truth for online drift, so we compare the live distribution to the training-time reference
(``reference_profile.json``) rather than to labels.

Run as the first task of the ``data_drift_monitor`` Airflow DAG. Configuration is via
environment variables (see ``main``); secrets (Postgres credentials) come from a k8s Secret.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

import numpy as np
import psycopg2
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("drift_monitor")

#: PSI interpretation thresholds (standard): < warn stable, warn..alert moderate, >= alert significant.
STATUS_STABLE, STATUS_MODERATE, STATUS_SIGNIFICANT = "stable", "moderate", "significant"


def _load_reference(path: Path) -> dict:
    """Load the reference profile (bin edges + expected proportions per feature)."""
    with path.open() as fh:
        return json.load(fh)


def _observed_proportions(values: np.ndarray, bin_edges: list[float], n_bins: int) -> np.ndarray:
    """Bucket ``values`` into the reference bins and return their proportions.

    ``bin_edges`` are the interior edges; ``np.digitize`` maps values below the first edge
    to bin 0 and values at/above the last edge to the final bin, giving ``len(edges)+1`` bins.
    """
    idx = np.digitize(values, bin_edges, right=False)
    counts = np.bincount(idx, minlength=n_bins)[:n_bins]
    total = counts.sum()
    return counts / total if total else counts.astype(float)


def _psi(expected: np.ndarray, observed: np.ndarray, epsilon: float) -> float:
    """Population Stability Index between expected and observed proportions."""
    exp = np.clip(expected, epsilon, None)
    obs = np.clip(observed, epsilon, None)
    return float(np.sum((obs - exp) * np.log(obs / exp)))


def _status(psi: float, warn: float, alert: float) -> str:
    if psi >= alert:
        return STATUS_SIGNIFICANT
    if psi >= warn:
        return STATUS_MODERATE
    return STATUS_STABLE


def _fetch_current(dsn: str, table: str, features: list[str]) -> dict[str, np.ndarray]:
    """Read the latest snapshot of the feature columns from the offline store.

    Uses the rows at the maximum ``event_timestamp`` so the comparison reflects the current
    as-of feature distribution (not the whole history).
    """
    cols = ", ".join(features)
    query = (
        f"SELECT {cols} FROM {table} "
        f"WHERE event_timestamp = (SELECT MAX(event_timestamp) FROM {table})"
    )
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
    arr = np.array(rows, dtype=float)
    if arr.size == 0:
        return {f: np.array([]) for f in features}
    return {f: arr[:, i] for i, f in enumerate(features)}


def main() -> None:
    """Compute PSI per feature and push the drift gauges to the Pushgateway."""
    ref_path = Path(os.getenv("DRIFT_REFERENCE_PATH", "reference_profile.json"))
    pushgateway = os.getenv("PUSHGATEWAY_URL", "pushgateway.observability.svc.cluster.local:9091")
    job = os.getenv("DRIFT_JOB_NAME", "data_drift_monitor")
    warn = float(os.getenv("DRIFT_PSI_WARN", "0.1"))
    alert = float(os.getenv("DRIFT_PSI_ALERT", "0.25"))
    epsilon = float(os.getenv("DRIFT_PSI_EPSILON", "1e-6"))
    table = os.getenv("DRIFT_SOURCE_TABLE", "gold.feat_customer_total_orders_90d")

    dsn = (
        f"host={os.environ['DRIFT_PG_HOST']} port={os.getenv('DRIFT_PG_PORT', '5432')} "
        f"dbname={os.environ['POSTGRES_DB']} user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']} sslmode=disable"
    )

    reference = _load_reference(ref_path)
    features = list(reference["features"].keys())
    logger.info("Scoring drift for features %s from %s", features, table)

    observed = _fetch_current(dsn, table, features)
    n_obs = int(max((v.size for v in observed.values()), default=0))
    if n_obs == 0:
        raise RuntimeError(f"No rows returned from {table}; cannot score drift")

    registry = CollectorRegistry()
    g_psi = Gauge("fraud_feature_drift_psi", "PSI per feature vs training reference",
                  ["feature"], registry=registry)
    g_alert = Gauge("fraud_feature_drift_alert",
                    "1 if any feature PSI >= alert threshold else 0", registry=registry)
    g_max = Gauge("fraud_feature_drift_max_psi", "Max PSI across features", registry=registry)
    g_n = Gauge("fraud_feature_drift_observations", "Rows scored in this run", registry=registry)

    max_psi = 0.0
    for feat, spec in reference["features"].items():
        edges = spec["bin_edges"]
        expected = np.array(spec["expected_proportions"], dtype=float)
        obs_props = _observed_proportions(observed[feat], edges, len(expected))
        psi = _psi(expected, obs_props, epsilon)
        max_psi = max(max_psi, psi)
        g_psi.labels(feature=feat).set(psi)
        logger.info("feature=%s psi=%.4f status=%s", feat, psi, _status(psi, warn, alert))

    g_max.set(max_psi)
    g_alert.set(1.0 if max_psi >= alert else 0.0)
    g_n.set(n_obs)

    push_to_gateway(pushgateway, job=job, registry=registry)
    logger.info("Pushed drift metrics to %s (job=%s): max_psi=%.4f, alert=%s, n=%d",
                pushgateway, job, max_psi, max_psi >= alert, n_obs)


if __name__ == "__main__":
    main()
