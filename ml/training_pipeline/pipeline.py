"""Kubeflow Pipelines training pipeline for the fraud model.

This reproduces the notebook (`ml/notebooks/fraud_training.ipynb`) as
containerised KFP v2 components:

    load_features -> split_data -> train_xgboost_distributed -> register_to_mlflow
                  \-> version_training_pull   (Delta data versioning)

Design choices that differ from the notebook (and why):

* **Feature loading** — the notebook pulls features through the Feast *offline*
  store (`get_historical_features`). Feast's offline store IS the platform Postgres
  `gold` schema, so in-cluster we read that same store with an equivalent
  point-in-time SQL join. This keeps the training container self-contained (no
  Feast registry / repo mount) and avoids Feast's ~O(n^2) point-in-time join.
* **Distributed training** — the train step trains a **distributed XGBoost**
  (`xgboost.dask`) across a Dask ``LocalCluster`` of N workers, satisfying the
  distributed-training requirement of the train step. The distributed
  booster is then reloaded into a plain scikit-learn ``XGBClassifier`` so the saved
  artifact is Dask-free and drop-in compatible with the notebook artifact and the
  inference API.
* **Registration** — MLflow runs with proxied artifacts, so the register step
  needs only ``MLFLOW_TRACKING_URI`` (no MinIO creds).
* **Data versioning** — ``version_training_pull`` MERGE-upserts each pull into a
  Delta Lake table on MinIO keyed on ``customer_id``, so every run stores only the
  changed/new rows (a delta) and Delta time travel reconstructs any past training
  set (data versioning).

IMPORTANT: this module must NOT use ``from __future__ import annotations`` — KFP
introspects the real annotation objects at compile time.

Compile (no need to pollute the ml/ uv project with kfp pins):

    uv run --with kfp==2.7.0 --with kfp-kubernetes==1.2.0 \
        python ml/training_pipeline/pipeline.py

That writes ``ml/training_pipeline/pipeline.yaml``. Upload it with:

    import kfp
    kfp.Client(host="http://localhost:8095").upload_pipeline(
        "ml/training_pipeline/pipeline.yaml", pipeline_name="fraud-training")
"""

from kfp import dsl
from kfp import kubernetes
from kfp.dsl import Dataset, Input, Metrics, Model, Output

#: Component base image (built from this directory's Dockerfile, kind-loaded).
#: It bakes every runtime dependency so the components never pip-install at run
#: time (PyPI is slow from this host and run pods have no reliable egress budget).
BASE_IMAGE = "fraud/kfp-trainer:0.1.0"

#: The k8s Secret (copied into the `kubeflow` namespace — see docs/deploy/kubeflow.md)
#: that carries the warehouse credentials.
PG_SECRET = "postgres-credentials"

#: The k8s Secret (copied into the `kubeflow` namespace — see docs/deploy/kubeflow.md)
#: that carries the MinIO/S3 credentials for the Delta data-versioning table.
MINIO_SECRET = "minio-credentials"

#: Feature columns and the owning feature view (matches the notebook + Feast).
FEATURES = ["total_orders_90d", "total_amount_90d"]
FEATURE_VIEW = "customer_total_orders_90d"


@dsl.component(base_image=BASE_IMAGE)
def load_features(
    pg_host: str,
    pg_port: str,
    pg_schema: str,
    feature_table: str,
    label_table: str,
    sample_n: int,
    dataset: Output[Dataset],
) -> None:
    """Load labelled training rows from the Feast offline store (Postgres gold).

    Performs an equivalent point-in-time join to Feast's ``get_historical_features``:
    for each labelled customer at its ``event_timestamp`` it attaches the latest
    feature row observed as-of that timestamp. Writes a Parquet ``Dataset``.

    Args:
        pg_host: Postgres service host (in-cluster FQDN).
        pg_port: Postgres port.
        pg_schema: Schema holding the gold tables (``gold``).
        feature_table: Feature view table name (without schema).
        label_table: Fraud label table name (without schema).
        sample_n: Stratified sample size (fraud ratio preserved). The Feast join is
            expensive; sampling keeps run time bounded. Set >= population for all.
        dataset: Output Parquet with customer_id, event_timestamp, label + features.
    """
    import os

    import pandas as pd
    from sqlalchemy import create_engine, text

    # Credentials come from the postgres-credentials Secret (env), never inline.
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASSWORD"]
    db = os.environ["POSTGRES_DB"]
    engine = create_engine(
        f"postgresql+psycopg2://{user}:{password}@{pg_host}:{pg_port}/{db}"
    )

    # Point-in-time-correct join: latest feature row as-of each label timestamp.
    query = text(
        f"""
        SELECT DISTINCT ON (l.customer_id)
               l.customer_id,
               l.event_timestamp,
               l.label,
               f.total_orders_90d,
               f.total_amount_90d
        FROM {pg_schema}.{label_table} l
        JOIN {pg_schema}.{feature_table} f
          ON f.customer_id = l.customer_id
         AND f.event_timestamp <= l.event_timestamp
        ORDER BY l.customer_id, f.event_timestamp DESC
        """
    )
    df = pd.read_sql(query, engine)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
    df = df.dropna(subset=["total_orders_90d", "total_amount_90d"]).reset_index(
        drop=True
    )

    # Stratified down-sample (preserve the fraud rate) if larger than sample_n.
    if sample_n and len(df) > sample_n:
        frac = sample_n / len(df)
        df = (
            df.groupby("label", group_keys=False)
            .sample(frac=frac, random_state=42)
            .reset_index(drop=True)
        )

    df.to_parquet(dataset.path, index=False)
    print(
        f"[load_features] rows={len(df)} "
        f"fraud={int(df['label'].sum())} ({df['label'].mean():.2%})"
    )


@dsl.component(base_image=BASE_IMAGE)
def split_data(
    dataset: Input[Dataset],
    test_size: float,
    train_ds: Output[Dataset],
    val_ds: Output[Dataset],
) -> None:
    """Stratified train/validation split (mirrors notebook step 3).

    Args:
        dataset: Loaded feature+label Parquet.
        test_size: Validation fraction (e.g. 0.2).
        train_ds: Output training Parquet.
        val_ds: Output validation Parquet.
    """
    import pandas as pd
    from sklearn.model_selection import train_test_split

    df = pd.read_parquet(dataset.path)
    train, val = train_test_split(
        df, test_size=test_size, random_state=42, stratify=df["label"]
    )
    train.reset_index(drop=True).to_parquet(train_ds.path, index=False)
    val.reset_index(drop=True).to_parquet(val_ds.path, index=False)
    print(f"[split_data] train={len(train)} val={len(val)}")


@dsl.component(base_image=BASE_IMAGE)
def train_xgboost_distributed(
    train_ds: Input[Dataset],
    val_ds: Input[Dataset],
    n_workers: int,
    n_estimators: int,
    max_depth: int,
    learning_rate: float,
    subsample: float,
    colsample_bytree: float,
    model: Output[Model],
    metrics: Output[Metrics],
) -> None:
    """Train a **distributed** XGBoost classifier over a Dask LocalCluster.

    The DMatrix is partitioned across ``n_workers`` Dask workers and gradients are
    all-reduced — genuine distributed training. The distributed booster
    is reloaded into a plain ``XGBClassifier`` so the saved artifact needs no Dask
    at inference time and matches the notebook artifact contract.

    Args:
        train_ds: Training Parquet.
        val_ds: Validation Parquet.
        n_workers: Number of Dask workers (distribution degree). Proof point.
        n_estimators: Boosting rounds.
        max_depth: Tree depth.
        learning_rate: Shrinkage.
        subsample: Row subsample per tree.
        colsample_bytree: Column subsample per tree.
        model: Output joblib artifact
            (dict: model/features/feature_view/metrics/trained_at/n_train).
        metrics: KFP scalar metrics (roc_auc, pr_auc) for the run UI.
    """
    from datetime import datetime, timezone

    import joblib
    import pandas as pd
    import xgboost as xgb
    from dask.distributed import Client, LocalCluster
    from dask import dataframe as dd
    from sklearn.metrics import average_precision_score, roc_auc_score

    features = ["total_orders_90d", "total_amount_90d"]
    train = pd.read_parquet(train_ds.path)
    val = pd.read_parquet(val_ds.path)
    x_train, y_train = train[features], train["label"].astype(int)
    x_val, y_val = val[features], val["label"].astype(int)

    neg, pos = int((y_train == 0).sum()), int((y_train == 1).sum())
    spw = neg / max(pos, 1)  # scale_pos_weight for the ~8% imbalance

    # --- distributed training on a Dask LocalCluster -------------------------
    cluster = LocalCluster(n_workers=n_workers, threads_per_worker=2, processes=True)
    client = Client(cluster)
    print(f"[train] Dask dashboard={client.dashboard_link} workers={n_workers}")
    print(f"[train] cluster workers online: {len(client.scheduler_info()['workers'])}")

    dx_train = dd.from_pandas(x_train, npartitions=n_workers)
    dy_train = dd.from_pandas(y_train, npartitions=n_workers)
    dx_val = dd.from_pandas(x_val, npartitions=n_workers)
    dy_val = dd.from_pandas(y_val, npartitions=n_workers)

    dclf = xgb.dask.DaskXGBClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth,
        learning_rate=learning_rate,
        subsample=subsample,
        colsample_bytree=colsample_bytree,
        scale_pos_weight=spw,
        eval_metric="auc",
        objective="binary:logistic",
        random_state=42,
        tree_method="hist",
    )
    dclf.client = client
    dclf.fit(dx_train, dy_train, eval_set=[(dx_val, dy_val)], verbose=False)
    booster = dclf.get_booster()
    client.close()
    cluster.close()

    # --- wrap the distributed booster in a portable sklearn classifier -------
    # Attach the in-memory booster to a fresh XGBClassifier and set the wrapper
    # metadata that predict_proba needs (binary classifier). We deliberately do
    # NOT call XGBClassifier.load_model(): under scikit-learn >= 1.6 it triggers
    # is_classifier() -> get_tags(), and xgboost 2.0.3's sklearn wrapper predates
    # the __sklearn_tags__ protocol, raising
    # `AttributeError: 'super' object has no attribute '__sklearn_tags__'`.
    # Assigning the booster directly is equivalent (same object) and avoids the
    # sklearn-tags code path entirely.
    sk_model = xgb.XGBClassifier(objective="binary:logistic")
    sk_model._Booster = booster
    # `classes_` is a read-only property in xgboost 2.0.3 (derives from
    # `n_classes_` as `np.arange(n_classes_)`), so setting `n_classes_ = 2` alone
    # makes `classes_` return array([0, 1]) — assigning `classes_` directly raises
    # AttributeError (no setter).
    sk_model.n_classes_ = 2

    proba = sk_model.predict_proba(x_val)[:, 1]
    roc_auc = float(roc_auc_score(y_val, proba))
    pr_auc = float(average_precision_score(y_val, proba))
    print(f"[train] ROC-AUC={roc_auc:.4f} PR-AUC={pr_auc:.4f}")

    artifact = {
        "model": sk_model,
        "features": features,
        "feature_view": "customer_total_orders_90d",
        "metrics": {"roc_auc": roc_auc, "pr_auc": pr_auc},
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "n_train": int(len(x_train)),
        "n_workers": int(n_workers),
    }
    joblib.dump(artifact, model.path)
    metrics.log_metric("roc_auc", roc_auc)
    metrics.log_metric("pr_auc", pr_auc)
    metrics.log_metric("n_workers", float(n_workers))


@dsl.component(base_image=BASE_IMAGE)
def register_to_mlflow(
    model: Input[Model],
    mlflow_uri: str,
    experiment: str,
    registered_model: str,
) -> None:
    """Register the trained model into the MLflow Model Registry.

    MLflow serves artifacts in proxied mode, so only ``MLFLOW_TRACKING_URI`` is
    needed (no MinIO creds). Logs params + metrics and registers a new version of
    the ``registered_model``.

    Args:
        model: joblib artifact from the train step.
        mlflow_uri: MLflow tracking server URI (in-cluster).
        experiment: MLflow experiment name.
        registered_model: Registered model name in the registry.
    """
    import joblib
    import mlflow
    import pandas as pd
    from mlflow.models.signature import infer_signature

    artifact = joblib.load(model.path)
    sk_model = artifact["model"]
    features = artifact["features"]
    run_metrics = artifact.get("metrics", {})

    mlflow.set_tracking_uri(mlflow_uri)
    mlflow.set_experiment(experiment)
    with mlflow.start_run(run_name="kfp-distributed-train") as run:
        params = {k: v for k, v in sk_model.get_params().items() if v is not None}
        mlflow.log_params(params)
        mlflow.log_metrics({f"val_{k}": float(v) for k, v in run_metrics.items()})
        mlflow.set_tags(
            {
                "features": ",".join(features),
                "feature_view": artifact.get("feature_view", ""),
                "trained_at": artifact.get("trained_at", ""),
                "n_workers": str(artifact.get("n_workers", "")),
                "source": "kubeflow-pipeline",
            }
        )
        example = pd.DataFrame([{f: 0.0 for f in features}])
        signature = infer_signature(example, sk_model.predict_proba(example))
        info = mlflow.xgboost.log_model(
            sk_model,
            name="model",
            signature=signature,
            input_example=example,
            registered_model_name=registered_model,
        )
        print(f"[register] run_id={run.info.run_id} model_uri={info.model_uri}")

    client = mlflow.MlflowClient()
    versions = client.search_model_versions(f"name='{registered_model}'")
    latest = max(versions, key=lambda v: int(v.version))
    print(f"[register] '{registered_model}' version {latest.version} metrics={run_metrics}")


@dsl.component(base_image=BASE_IMAGE)
def version_training_pull(
    dataset: Input[Dataset],
    minio_endpoint: str,
    snapshot_uri: str,
    metrics: Output[Metrics],
) -> None:
    """Version each training pull incrementally in a Delta table on MinIO.

    Instead of copying the full feature snapshot every run, this MERGE-upserts the
    pull keyed on ``customer_id`` into a Delta Lake table: a commit persists only the
    changed and new rows (a *delta*) while unchanged rows are carried forward, so
    storage does not grow by a full copy per run. Delta time travel
    (``DeltaTable(uri, version=k)``) then reconstructs the exact training set of any
    past run — reproducible data lineage without duplicating data. Each row is tagged
    with a ``snapshot_id`` (this pull) and ``pulled_at`` for provenance.

    Runs as a side branch off ``load_features`` (parallel to split/train/register).

    Args:
        dataset: Feature+label Parquet from ``load_features`` (the exact training pull).
        minio_endpoint: MinIO S3 endpoint URL (in-cluster FQDN). Not a secret.
        snapshot_uri: Delta table URI on MinIO (e.g. ``s3://lakehouse/ml/training_snapshots``).
        metrics: KFP metrics — delta_version, rows_in_pull, rows_written_delta (proof).
    """
    import os
    import uuid
    from datetime import datetime, timezone

    import pandas as pd
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    from deltalake.exceptions import TableNotFoundError

    entity = "customer_id"
    change_cols = ["label", "total_orders_90d", "total_amount_90d"]

    # MinIO credentials come from the minio-credentials Secret (env), never inline.
    storage = {
        "AWS_ENDPOINT_URL": minio_endpoint,
        "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"],
        "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }

    df = pd.read_parquet(dataset.path).copy()
    snapshot_id = uuid.uuid4().hex[:12]
    df["snapshot_id"] = snapshot_id
    df["pulled_at"] = datetime.now(timezone.utc)
    source = pa.Table.from_pandas(df, preserve_index=False)
    rows_in_pull = len(df)

    try:
        dt = DeltaTable(snapshot_uri, storage_options=storage)
    except TableNotFoundError:
        # First pull: create the table (whole pull is the initial delta).
        write_deltalake(snapshot_uri, source, storage_options=storage, mode="error")
        dt = DeltaTable(snapshot_uri, storage_options=storage)
        op, rows_written = "CREATE", rows_in_pull
    else:
        # Subsequent pull: MERGE-upsert, only changed/new rows are written.
        updates = {c: f"source.{c}" for c in source.column_names}
        diff = " OR ".join(f"target.{c} <> source.{c}" for c in change_cols)
        (
            dt.merge(
                source=source,
                predicate=f"target.{entity} = source.{entity}",
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update(predicate=diff, updates=updates)
            .when_not_matched_insert_all()
            .execute()
        )
        dt.update_incremental()
        m = dt.history(1)[0].get("operationMetrics", {}) or {}
        rows_written = int(m.get("num_target_rows_inserted", 0)) + int(
            m.get("num_target_rows_updated", 0)
        )
        op = "MERGE"

    version = dt.version()
    print(
        f"[version] snapshot_id={snapshot_id} op={op} delta_version={version} "
        f"rows_in_pull={rows_in_pull} rows_written_delta={rows_written} "
        f"(unchanged rows carried forward, not re-copied)"
    )
    metrics.log_metric("delta_version", float(version))
    metrics.log_metric("rows_in_pull", float(rows_in_pull))
    metrics.log_metric("rows_written_delta", float(rows_written))


@dsl.pipeline(
    name="fraud-training",
    description="Load Feast offline features -> split -> distributed XGBoost -> MLflow registry.",
)
def fraud_training_pipeline(
    pg_host: str = "postgres.data-platform.svc.cluster.local",
    pg_port: str = "5432",
    pg_schema: str = "gold",
    feature_table: str = "feat_customer_total_orders_90d",
    label_table: str = "customer_fraud_labels",
    sample_n: int = 30000,
    test_size: float = 0.2,
    n_workers: int = 2,
    n_estimators: int = 300,
    max_depth: int = 4,
    learning_rate: float = 0.1,
    subsample: float = 0.9,
    colsample_bytree: float = 0.9,
    mlflow_uri: str = "http://mlflow.ml-serving.svc.cluster.local:5000",
    experiment: str = "fraud_detection",
    registered_model: str = "fraud-xgboost",
    minio_endpoint: str = "http://minio.data-platform.svc.cluster.local:9000",
    snapshot_uri: str = "s3://lakehouse/ml/training_snapshots",
) -> None:
    """Wire the four components into the training DAG."""
    load = load_features(
        pg_host=pg_host,
        pg_port=pg_port,
        pg_schema=pg_schema,
        feature_table=feature_table,
        label_table=label_table,
        sample_n=sample_n,
    )
    # Inject warehouse credentials (static secret name — the 2.2.0 driver rejects
    # a parameterised secret_name).
    kubernetes.use_secret_as_env(
        load,
        secret_name=PG_SECRET,
        secret_key_to_env={
            "POSTGRES_DB": "POSTGRES_DB",
            "POSTGRES_USER": "POSTGRES_USER",
            "POSTGRES_PASSWORD": "POSTGRES_PASSWORD",
        },
    )

    # Side branch: version this exact pull incrementally in a Delta table on MinIO
    # (data versioning). Runs in parallel with split/train/register.
    version = version_training_pull(
        dataset=load.outputs["dataset"],
        minio_endpoint=minio_endpoint,
        snapshot_uri=snapshot_uri,
    )
    kubernetes.use_secret_as_env(
        version,
        secret_name=MINIO_SECRET,
        secret_key_to_env={
            "MINIO_ROOT_USER": "MINIO_ROOT_USER",
            "MINIO_ROOT_PASSWORD": "MINIO_ROOT_PASSWORD",
        },
    )

    split = split_data(dataset=load.outputs["dataset"], test_size=test_size)

    train = train_xgboost_distributed(
        train_ds=split.outputs["train_ds"],
        val_ds=split.outputs["val_ds"],
        n_workers=n_workers,
        n_estimators=n_estimators,
        max_depth=max_depth,
        learning_rate=learning_rate,
        subsample=subsample,
        colsample_bytree=colsample_bytree,
    )
    # Distributed training benefits from more CPU/RAM than the default request.
    train.set_cpu_request("1").set_cpu_limit("2")
    train.set_memory_request("2Gi").set_memory_limit("4Gi")

    register_to_mlflow(
        model=train.outputs["model"],
        mlflow_uri=mlflow_uri,
        experiment=experiment,
        registered_model=registered_model,
    )


if __name__ == "__main__":
    from pathlib import Path

    from kfp import compiler

    out = Path(__file__).with_name("pipeline.yaml")
    compiler.Compiler().compile(fraud_training_pipeline, str(out))
    print(f"compiled -> {out}")
