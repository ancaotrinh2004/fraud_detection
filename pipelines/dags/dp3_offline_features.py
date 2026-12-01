"""DP3 — offline feature table pipeline.

Builds and validates ``feat_customer_total_orders_90d`` (per-customer trailing
90-day order counts / spend) from the Silver table into the Gold warehouse:

    offline_features  ->  validate_features

The feature table carries ``event_timestamp`` and ``created`` columns and is the
source Feast reads from.
"""

from __future__ import annotations

import pendulum
from airflow import DAG

from pipelines.dags.spark_k8s import spark_job_task

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=2),
}

with DAG(
    dag_id="dp3_offline_features",
    description="Offline feature table feat_customer_total_orders_90d (ingest + validate).",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["dp3", "features", "spark"],
) as dag:
    build_features = spark_job_task(
        task_id="offline_features",
        module="processing.spark_jobs.offline_features",
        with_warehouse=True,
    )
    validate_features = spark_job_task(
        task_id="validate_features",
        module="processing.spark_jobs.feature_validate",
        with_warehouse=True,
    )

    build_features >> validate_features
