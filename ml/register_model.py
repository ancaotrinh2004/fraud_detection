"""Register a trained fraud model into the MLflow Model Registry.

Loads the `.joblib` artifact produced by the notebook (or the Kubeflow
train step), logs its **hyperparameters + metrics + weights** to MLflow, and
registers a new version of the ``fraud-xgboost`` registered model.

MLflow runs with **proxied artifacts** (`--serve-artifacts`), so the client needs
only ``MLFLOW_TRACKING_URI`` — no MinIO/S3 credentials (see
`docs/deploy/mlflow.md`). The artifact upload goes through the tracking server via
the ``mlflow-artifacts:/`` scheme.

Usage:
    MLFLOW_TRACKING_URI=http://localhost:5000 uv run python register_model.py \
        --model-path models/fraud_xgb.joblib
"""

import argparse
import os

import joblib
import mlflow
from mlflow.models.signature import infer_signature

#: Registered model name in the MLflow Model Registry.
REGISTERED_MODEL = "fraud-xgboost"
#: Experiment the training runs are logged under.
EXPERIMENT = "fraud_detection"


def register(model_path: str, tracking_uri: str) -> str:
    """Log and register the model artifact; return the new registry version.

    Args:
        model_path: Path to the ``.joblib`` artifact
            (dict with ``model``/``features``/``metrics``/...).
        tracking_uri: MLflow tracking server URI.

    Returns:
        The registered model version (as a string).
    """
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT)

    artifact = joblib.load(model_path)
    model = artifact["model"]
    features = artifact["features"]
    metrics = artifact.get("metrics", {})

    with mlflow.start_run(run_name="register-from-joblib") as run:
        # Hyperparameters (weights are captured by the model artifact itself).
        params = {k: v for k, v in model.get_params().items() if v is not None}
        mlflow.log_params(params)
        mlflow.log_metrics({f"val_{k}": float(v) for k, v in metrics.items()})
        mlflow.set_tags(
            {
                "features": ",".join(features),
                "feature_view": artifact.get("feature_view", ""),
                "trained_at": artifact.get("trained_at", ""),
                "source": "joblib",
            }
        )

        # A tiny input example lets MLflow infer the model signature.
        import pandas as pd

        example = pd.DataFrame([{f: 0.0 for f in features}])
        signature = infer_signature(example, model.predict_proba(example))

        info = mlflow.xgboost.log_model(
            model,
            name="model",
            signature=signature,
            input_example=example,
            registered_model_name=REGISTERED_MODEL,
        )
        print(f"[register] run_id={run.info.run_id} model_uri={info.model_uri}")

    # Look up the version just created for this run.
    client = mlflow.MlflowClient()
    versions = client.search_model_versions(f"name='{REGISTERED_MODEL}'")
    latest = max(versions, key=lambda v: int(v.version))
    print(
        f"[register] registered '{REGISTERED_MODEL}' version {latest.version} "
        f"(metrics={metrics})"
    )
    return latest.version


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Register a fraud model in MLflow.")
    parser.add_argument("--model-path", default="models/fraud_xgb.joblib")
    parser.add_argument(
        "--tracking-uri",
        default=os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000"),
    )
    args = parser.parse_args()
    register(args.model_path, args.tracking_uri)


if __name__ == "__main__":
    main()
