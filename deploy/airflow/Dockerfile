# Airflow control-plane image for the fraud-detection platform.
#
# Bakes the `pipelines/` package (the DP1/DP2/DP3 DAGs + the shared
# KubernetesPodOperator factory) into the official Airflow image so the
# scheduler/webserver load them WITHOUT git-sync (the repo is not a git repo on
# this host) and WITHOUT a PyPI install (network-constrained — the base image
# already ships `apache-airflow-providers-cncf-kubernetes`).
#
# Pinned to Airflow 2.9.3 to match Helm chart apache-airflow/airflow 1.15.0.
FROM apache/airflow:2.9.3-python3.11

# Project root holding the importable `pipelines` package. DAG modules do
# `from pipelines.dags.spark_k8s import spark_job_task`, so this dir must be on
# PYTHONPATH and the DAGs folder must point inside it.
ENV AIRFLOW_PROJECT_HOME=/opt/airflow/project \
    PYTHONPATH=/opt/airflow/project \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/project/pipelines/dags

# Default Airflow Variables consumed by the DAGs (variables live in
# Airflow and are reused across pipelines). Read as `AIRFLOW_VAR_<KEY>` by
# `Variable.get(...)`; still overridable from the UI/CLI later.
ENV AIRFLOW_VAR_LAKEHOUSE_SPARK_IMAGE=fraud/spark-jobs:0.1.0 \
    AIRFLOW_VAR_RAW_TRANSACTIONS_PATH=s3a://raw-transactions/offline \
    AIRFLOW_VAR_BRONZE_TRANSACTIONS_PATH=s3a://lakehouse/bronze/raw_transactions \
    AIRFLOW_VAR_SILVER_TRANSACTIONS_PATH=s3a://lakehouse/silver/stg_transactions \
    AIRFLOW_VAR_GOLD_SCHEMA=gold

# Copy the DAGs/pipeline code (owned by the airflow user, group 0 for OpenShift
# compatibility as recommended by the base image).
COPY --chown=airflow:0 pipelines/ ${AIRFLOW_PROJECT_HOME}/pipelines/
