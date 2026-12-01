"""KServe custom predictor for the fraud-xgboost model (loaded via MLflow).

Follows the KServe custom-predictor pattern: subclass ``kserve.Model``, implement
``load()`` (pull the model from the MLflow registry, set ``ready``) and ``predict()``
(KServe v1 protocol). Unlike the built-in xgboost runtime this loads the model THROUGH
MLflow, so the served version is selected by config/alias — see
:class:`inference_predictor.config.PredictorConfig`.

``predict`` returns ``P(fraud)`` (``predict_proba`` of the positive class), so the
response is ``{"predictions": [prob, ...]}`` — the shape the Feature Retrieval API's
``/predict`` already consumes.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
from kserve import Model

from .config import PredictorConfig


class FraudPredictor(Model):
    """Serve fraud probabilities from an MLflow-registered XGBoost model."""

    def __init__(self, name: str, config: PredictorConfig) -> None:
        """Configure the predictor. ``name`` is the KServe model name (URL path)."""
        super().__init__(name)
        self._config = config
        self._model: Any = None
        self.loaded_uri: str | None = None

    def load(self) -> bool:
        """Load the model from the MLflow registry and mark the predictor ready.

        Loaded lazily via ``mlflow.xgboost`` so the returned ``XGBClassifier`` exposes
        ``predict_proba`` (probabilities), which the built-in mlflow runtime does not.
        """
        import mlflow  # imported here so unit tests need not install mlflow

        mlflow.set_tracking_uri(self._config.tracking_uri)
        self._model = mlflow.xgboost.load_model(self._config.model_uri)
        self.loaded_uri = self._config.model_uri
        self.ready = True
        return self.ready

    def predict(
        self, payload: dict[str, Any], headers: dict[str, str] | None = None
    ) -> dict[str, Any]:
        """Score a KServe v1 request ``{"instances": [[...], ...]}``.

        Instances are ordered feature vectors (``config.features`` order); the response
        is ``{"predictions": [P(fraud), ...]}``.
        """
        instances = payload["instances"]
        frame = pd.DataFrame(instances, columns=self._config.features)
        proba = self._model.predict_proba(frame)[:, 1]
        return {"predictions": [float(p) for p in proba]}
