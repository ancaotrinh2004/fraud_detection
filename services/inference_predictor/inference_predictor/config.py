"""Runtime configuration for the custom fraud predictor.

Values come from ``INF_``-prefixed environment variables so the SAME image can serve
any registered model version without a rebuild. The model is loaded THROUGH the MLflow
registry (``models:/<name>/<version>`` or ``models:/<name>@<alias>``), so switching the
served version is just an env change (or moving an MLflow alias) + a pod restart — no
re-publish, no image rebuild.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PredictorConfig:
    """Resolved predictor configuration."""

    tracking_uri: str
    registry_name: str
    model_version: str | None
    model_alias: str | None
    features: list[str]

    @property
    def model_uri(self) -> str:
        """MLflow registry URI to load. An alias takes precedence over a version.

        Using ``models:/<name>@<alias>`` means a new champion can be promoted in the
        MLflow registry and picked up on the next restart with no config change at all.
        """
        if self.model_alias:
            return f"models:/{self.registry_name}@{self.model_alias}"
        version = self.model_version or "latest"
        return f"models:/{self.registry_name}/{version}"


def get_config() -> PredictorConfig:
    """Build the predictor config from ``INF_`` environment variables."""
    features = os.environ.get("INF_FEATURES", "total_orders_90d,total_amount_90d")
    return PredictorConfig(
        tracking_uri=os.environ.get(
            "INF_MLFLOW_TRACKING_URI",
            "http://mlflow.ml-serving.svc.cluster.local:5000",
        ),
        registry_name=os.environ.get("INF_MODEL_REGISTRY_NAME", "fraud-xgboost"),
        model_version=os.environ.get("INF_MODEL_VERSION"),
        model_alias=os.environ.get("INF_MODEL_ALIAS"),
        features=[f.strip() for f in features.split(",") if f.strip()],
    )
