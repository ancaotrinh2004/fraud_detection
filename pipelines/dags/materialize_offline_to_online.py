"""materialize_offline_to_online — Feast offline -> online materialization.

Incrementally materializes the registered Feast feature views from the offline
store (PostgreSQL ``gold`` schema) into the online store (Redis), on a schedule:

    feast_apply  ->  materialize_incremental

* **feast_apply** refreshes the registry (idempotent) so the DAG is self-contained.
* **materialize_incremental** loads feature values up to the interval end into Redis.

Both stages run the platform Feast image on the cluster via KubernetesPodOperator.
Connections/variables come from Airflow Variables + k8s Secrets, reused across
pipelines. Credentials are injected from ``postgres-credentials``, never templated into the DAG.
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret

#: Namespace the Feast job pods run in (Airflow has pod-create RBAC here).
FEAST_JOB_NAMESPACE = "data-platform"
#: In-cluster endpoints for the Feast stores.
IN_CLUSTER_POSTGRES_HOST = "postgres.data-platform.svc.cluster.local"
IN_CLUSTER_REDIS_CONNECTION = "redis.ml-serving.svc.cluster.local:6379"

DEFAULT_ARGS = {
    "owner": "ml-eng",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=2),
}


def _feast_env() -> dict[str, str]:
    """Feast host/config env (secrets injected separately)."""
    return {
        "FEAST_PG_HOST": IN_CLUSTER_POSTGRES_HOST,
        "FEAST_PG_PORT": "5432",
        "FEAST_REDIS_CONNECTION": IN_CLUSTER_REDIS_CONNECTION,
    }


def _postgres_secrets() -> list[Secret]:
    """Map the ``postgres-credentials`` Secret keys to Feast env vars."""
    return [
        Secret("env", "POSTGRES_USER", "postgres-credentials", "POSTGRES_USER"),
        Secret("env", "POSTGRES_PASSWORD", "postgres-credentials", "POSTGRES_PASSWORD"),
        Secret("env", "POSTGRES_DB", "postgres-credentials", "POSTGRES_DB"),
    ]


def _feast_task(task_id: str, arguments: list[str]) -> KubernetesPodOperator:
    """Build a KubernetesPodOperator running the Feast CLI on the cluster."""
    return KubernetesPodOperator(
        task_id=task_id,
        name=task_id.replace("_", "-"),
        namespace=FEAST_JOB_NAMESPACE,
        image=Variable.get("feast_image", default_var="fraud/feast:0.1.0"),
        cmds=["feast", "-c", "feature_repo"],
        arguments=arguments,
        env_vars=_feast_env(),
        secrets=_postgres_secrets(),
        get_logs=True,
        is_delete_operator_pod=True,
        image_pull_policy="IfNotPresent",
    )


with DAG(
    dag_id="materialize_offline_to_online",
    description="Feast incremental materialization offline (Postgres) -> online (Redis).",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["feast", "materialize", "ml"],
) as dag:
    feast_apply = _feast_task("feast_apply", ["apply"])
    materialize_incremental = _feast_task(
        "materialize_incremental",
        ["materialize-incremental", "{{ data_interval_end.strftime('%Y-%m-%dT%H:%M:%S') }}"],
    )

    feast_apply >> materialize_incremental
