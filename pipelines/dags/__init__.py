"""DAG package.

Makes ``pipelines.dags`` an importable package so DAG modules can share the
``spark_k8s`` KubernetesPodOperator factory via
``from pipelines.dags.spark_k8s import spark_job_task``.
"""
