"""Shared factory that submits a Spark job module as a Kubernetes pod.

Every data pipeline (DP1/DP2/DP3) runs its Spark stages the same way: launch the
platform Spark image on the cluster with ``python3 -m <module>``. Centralising it
here keeps configuration (image, paths) in **Airflow Variables** and credentials
in **k8s Secrets**, both reused across pipelines.

The image and lakehouse paths come from Airflow Variables so they are set once
and shared:

    lakehouse_spark_image      e.g. fraud/spark-jobs:0.1.0
    raw_transactions_path      e.g. s3a://raw-transactions/offline
    bronze_transactions_path   e.g. s3a://lakehouse/bronze/raw_transactions
    silver_transactions_path   e.g. s3a://lakehouse/silver/stg_transactions

Credentials are injected from k8s Secrets — MinIO from ``minio-credentials`` and
(for gold stages) PostgreSQL from ``postgres-credentials`` — never templated into
the DAG.
"""

from __future__ import annotations

from airflow.models import Variable
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret

#: MinIO S3 endpoint reachable from inside the cluster (ClusterIP service).
IN_CLUSTER_MINIO_ENDPOINT = "http://minio.data-platform.svc.cluster.local:9000"

#: PostgreSQL host reachable from inside the cluster (ClusterIP service).
IN_CLUSTER_POSTGRES_HOST = "postgres.data-platform.svc.cluster.local"

#: Namespace the Spark job pods run in.
SPARK_JOB_NAMESPACE = "data-platform"


def _minio_env_secrets() -> list[Secret]:
    """Map the ``minio-credentials`` Secret keys to Spark job env vars."""
    return [
        Secret("env", "MINIO_ACCESS_KEY", "minio-credentials", "MINIO_ROOT_USER"),
        Secret("env", "MINIO_SECRET_KEY", "minio-credentials", "MINIO_ROOT_PASSWORD"),
    ]


def _postgres_env_secrets() -> list[Secret]:
    """Map the ``postgres-credentials`` Secret keys to Spark job env vars."""
    return [
        Secret("env", "POSTGRES_USER", "postgres-credentials", "POSTGRES_USER"),
        Secret("env", "POSTGRES_PASSWORD", "postgres-credentials", "POSTGRES_PASSWORD"),
        Secret("env", "POSTGRES_DB", "postgres-credentials", "POSTGRES_DB"),
    ]


def spark_job_task(
    task_id: str, module: str, *, with_warehouse: bool = False
) -> KubernetesPodOperator:
    """Build a KubernetesPodOperator that runs ``python3 -m <module>``.

    Args:
        task_id: Airflow task id.
        module: Dotted path of the Spark job module
            (e.g. ``processing.spark_jobs.raw_to_bronze_optimized``).
        with_warehouse: Also inject the PostgreSQL connection env + secret (for
            the gold / feature stages that write to the warehouse).

    Returns:
        A configured :class:`KubernetesPodOperator`.
    """
    env_vars = {
        "MINIO_ENDPOINT_URL": IN_CLUSTER_MINIO_ENDPOINT,
        "RAW_TRANSACTIONS_PATH": Variable.get(
            "raw_transactions_path", default_var="s3a://raw-transactions/offline"
        ),
        "BRONZE_TRANSACTIONS_PATH": Variable.get(
            "bronze_transactions_path",
            default_var="s3a://lakehouse/bronze/raw_transactions",
        ),
        "SILVER_TRANSACTIONS_PATH": Variable.get(
            "silver_transactions_path",
            default_var="s3a://lakehouse/silver/stg_transactions",
        ),
    }
    secrets = _minio_env_secrets()

    if with_warehouse:
        env_vars["POSTGRES_HOST"] = IN_CLUSTER_POSTGRES_HOST
        env_vars["GOLD_SCHEMA"] = Variable.get("gold_schema", default_var="gold")
        secrets = secrets + _postgres_env_secrets()

    return KubernetesPodOperator(
        task_id=task_id,
        name=task_id.replace("_", "-"),
        namespace=SPARK_JOB_NAMESPACE,
        image=Variable.get("lakehouse_spark_image", default_var="fraud/spark-jobs:0.1.0"),
        cmds=["python3", "-m", module],
        env_vars=env_vars,
        secrets=secrets,
        get_logs=True,
        is_delete_operator_pod=True,
        # Reuse a preloaded image on Kind; never pull from a registry.
        image_pull_policy="IfNotPresent",
    )
