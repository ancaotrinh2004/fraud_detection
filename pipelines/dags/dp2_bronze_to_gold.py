"""DP2 — Bronze -> Silver -> Gold data pipeline.

Ingest stages build the Silver Delta table and load the Gold star schema
(dim_customer SCD2, dim_merchant SCD2, fact_transaction) into PostgreSQL; the
validate stage asserts the star-schema invariants:

    bronze_to_silver  ->  silver_to_gold  ->  validate_gold

Gold stages run with the warehouse connection injected (see ``spark_k8s.py``).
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
    dag_id="dp2_bronze_to_gold",
    description="Bronze -> Silver -> Gold star schema (ingest + validate).",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["dp2", "silver", "gold", "spark"],
) as dag:
    bronze_to_silver = spark_job_task(
        task_id="bronze_to_silver",
        module="processing.spark_jobs.bronze_to_silver",
    )
    silver_to_gold = spark_job_task(
        task_id="silver_to_gold",
        module="processing.spark_jobs.silver_to_gold",
        with_warehouse=True,
    )
    validate_gold = spark_job_task(
        task_id="validate_gold",
        module="processing.spark_jobs.gold_validate",
        with_warehouse=True,
    )

    bronze_to_silver >> silver_to_gold >> validate_gold
