"""DP1 — raw -> Bronze data pipeline.

Two ordered stages, both running Spark jobs on the cluster:

    ingest_raw_to_bronze  ->  validate_bronze

* **ingest** runs the optimized raw->Bronze job (schema-evolution merge,
  de-duplication, skew/high-cardinality handling) and writes the Bronze Delta
  table in MinIO.
* **validate** runs the Bronze expectations gate; if any expectation fails the
  task fails and the pipeline stops (no bad data propagates to DP2).

Configuration (image, lakehouse paths) comes from Airflow Variables and MinIO
credentials from the ``minio-credentials`` k8s Secret — see ``spark_k8s.py``.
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
    dag_id="dp1_ingest_bronze",
    description="Raw external source -> Bronze Delta (ingest + validate).",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["dp1", "bronze", "spark"],
) as dag:
    ingest = spark_job_task(
        task_id="ingest_raw_to_bronze",
        module="processing.spark_jobs.raw_to_bronze_optimized",
    )
    validate = spark_job_task(
        task_id="validate_bronze",
        module="processing.spark_jobs.bronze_validate",
    )

    ingest >> validate
