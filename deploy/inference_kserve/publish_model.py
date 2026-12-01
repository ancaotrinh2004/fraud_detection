"""Publish the registered fraud-xgboost booster to MinIO for KServe serving.

KServe's xgboost ServingRuntime loads a raw booster file named ``model.bst`` from the
``storageUri`` prefix. The MLflow registry stores the model as an MLflow directory with
the booster as ``model.ubj``, which the runtime does not detect. This one-off job
therefore *promotes* the registered model to a stable serving location: it loads
``models:/<name>/<version>`` from the MLflow registry, extracts the native booster,
saves it as ``model.bst`` and uploads it to ``s3://<bucket>/<key_prefix>/model.bst``.

Serving from a stable prefix (not the run-specific MLflow path) also decouples the
InferenceService from MLflow's internal artifact layout — a common MLOps promotion step.

All credentials come from the environment (injected from the ``mlflow-credentials``
Secret); nothing is hard-coded.
"""

from __future__ import annotations

import os

import boto3
import mlflow
import xgboost as xgb

MODEL_NAME = os.environ.get("MODEL_NAME", "fraud-xgboost")
MODEL_VERSION = os.environ.get("MODEL_VERSION", "1")
TARGET_BUCKET = os.environ.get("TARGET_BUCKET", "mlflow")
TARGET_KEY_PREFIX = os.environ.get("TARGET_KEY_PREFIX", "kserve/fraud-xgboost")
LOCAL_MODEL_PATH = "/tmp/model.bst"


def main() -> None:
    """Load the registered model, extract the booster, upload it as model.bst."""
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    model_uri = f"models:/{MODEL_NAME}/{MODEL_VERSION}"
    print(f"[publish] downloading artifacts for {model_uri}")
    # Download the MLflow model directory and load ONLY the raw booster (model.ubj).
    # We deliberately avoid mlflow.xgboost.load_model (which rebuilds the sklearn
    # XGBClassifier) so the job is immune to xgboost/scikit-learn version skew — and
    # the booster is exactly what KServe's xgbserver serves.
    local_dir = mlflow.artifacts.download_artifacts(artifact_uri=model_uri)
    booster = xgb.Booster()
    booster.load_model(os.path.join(local_dir, "model.ubj"))
    print(f"[publish] booster features (order preserved): {booster.feature_names}")

    # Serve positionally: KServe's xgbserver builds its DMatrix from a bare numeric
    # matrix (no column names), and the Feature Retrieval API always sends values in the
    # trained column order, so we drop the booster's feature_names to skip predict-time
    # name validation entirely. (Callers MUST send the columns in this order:
    # total_orders_90d, total_amount_90d.)
    booster.feature_names = None

    # Save in the native binary layout KServe's xgbserver expects (model.bst).
    booster.save_model(LOCAL_MODEL_PATH)

    key = f"{TARGET_KEY_PREFIX}/model.bst"
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["MLFLOW_S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )
    s3.upload_file(LOCAL_MODEL_PATH, TARGET_BUCKET, key)
    print(f"[publish] uploaded s3://{TARGET_BUCKET}/{key}")


if __name__ == "__main__":
    main()
