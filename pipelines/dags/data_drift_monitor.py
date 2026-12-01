"""data_drift_monitor — periodic feature-drift monitoring + retrain trigger.

Runs on a schedule:

    score_drift  ->  trigger_retrain

* **score_drift** pulls the current feature distribution from the OFFLINE store
  (``gold.feat_customer_total_orders_90d``), scores it against the training-time reference
  with PSI, and pushes the drift gauges to the Prometheus Pushgateway (surfaced in Grafana).
  There is no ground truth for online drift, so the live distribution is compared to the
  baked reference profile rather than to labels.
* **trigger_retrain** is the final step: it calls the Kubeflow Pipelines API to start a new
  run of the training pipeline, so drift can kick off a retrain.

Both stages run the ``fraud/drift-monitor`` image on the cluster via KubernetesPodOperator
(same pattern as ``materialize_offline_to_online``). Credentials come from the
``postgres-credentials`` k8s Secret, never templated into the DAG.
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret

#: Namespace the monitor job pods run in (Airflow has pod-create RBAC here).
DRIFT_JOB_NAMESPACE = "data-platform"

#: In-cluster endpoints (not secrets).
IN_CLUSTER_POSTGRES_HOST = "postgres.data-platform.svc.cluster.local"
PUSHGATEWAY_URL = "pushgateway.observability.svc.cluster.local:9091"
KFP_HOST = "http://ml-pipeline.kubeflow.svc.cluster.local:8888"

DEFAULT_ARGS = {
    "owner": "ml-eng",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=2),
}


def _postgres_secrets() -> list[Secret]:
    """Map the ``postgres-credentials`` Secret keys to env vars."""
    return [
        Secret("env", "POSTGRES_USER", "postgres-credentials", "POSTGRES_USER"),
        Secret("env", "POSTGRES_PASSWORD", "postgres-credentials", "POSTGRES_PASSWORD"),
        Secret("env", "POSTGRES_DB", "postgres-credentials", "POSTGRES_DB"),
    ]


def _pod(task_id: str, command: list[str], env: dict[str, str],
         secrets: list[Secret] | None = None) -> KubernetesPodOperator:
    """Build a KubernetesPodOperator running the drift-monitor image on the cluster."""
    return KubernetesPodOperator(
        task_id=task_id,
        name=task_id.replace("_", "-"),
        namespace=DRIFT_JOB_NAMESPACE,
        image=Variable.get("drift_monitor_image", default_var="fraud/drift-monitor:0.1.0"),
        cmds=command,
        env_vars=env,
        secrets=secrets or [],
        get_logs=True,
        is_delete_operator_pod=True,
        image_pull_policy="IfNotPresent",
    )


with DAG(
    dag_id="data_drift_monitor",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bangkok"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["drift", "monitoring", "ml", "observability"],
) as dag:
    score_drift = _pod(
        "score_drift",
        command=["python", "drift_monitor.py"],
        env={
            "DRIFT_PG_HOST": IN_CLUSTER_POSTGRES_HOST,
            "DRIFT_PG_PORT": "5432",
            "PUSHGATEWAY_URL": PUSHGATEWAY_URL,
        },
        secrets=_postgres_secrets(),
    )
    trigger_retrain = _pod(
        "trigger_retrain",
        command=["python", "trigger_retrain.py"],
        env={"KFP_HOST": KFP_HOST},
    )

    score_drift >> trigger_retrain
