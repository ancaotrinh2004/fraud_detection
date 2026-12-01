"""Airflow orchestration pipelines.

Holds the DAG definitions for the data platform:

- ``dp1_ingest_bronze`` — raw to Bronze (ingest + validate).
- ``dp2_bronze_to_gold`` — Bronze to Silver/Gold (ingest + validate).
- ``dp3_offline_features`` — offline feature tables (ingest + validate).
- ``materialize_offline_to_online`` — Feast incremental materialization.
- ``data_drift_monitor`` — periodic drift detection and retrain trigger.
"""
