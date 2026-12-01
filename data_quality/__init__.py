"""Great Expectations data-quality package.

Runs Great Expectations suites against the real lakehouse data — the Bronze Delta
table (read from MinIO via delta-rs) and the Gold star-schema + feature tables
(read from PostgreSQL) — one suite per data pipeline (DP1/DP2/DP3). It:

* generates **Data Docs** (HTML validation report) into ``docs/data_quality``, and
* writes ``data_quality/gx_results.json`` — the real pass/fail + observed values,
  keyed by the same assertion keys used in :mod:`governance.platform_model`, so
  :mod:`governance.datahub_ingest` publishes *GX-measured* results to DataHub
  instead of hardcoded numbers.

This is the "richer Great Expectations suite" referenced by the in-pipeline Spark
gates (``processing/spark_jobs/*_validate.py``); those stay as the fast fail-fast
check, GX is the governance-grade validation + reporting layer.

Entry point:
    uv run python -m data_quality.run_checkpoints
"""
