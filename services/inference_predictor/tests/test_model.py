"""Unit tests for the FraudPredictor (predict + MLflow load), with fakes/mocks."""

import numpy as np

from inference_predictor.config import PredictorConfig
from inference_predictor.model import FraudPredictor

CONFIG = PredictorConfig(
    tracking_uri="http://mlflow:5000",
    registry_name="fraud-xgboost",
    model_version="1",
    model_alias=None,
    features=["total_orders_90d", "total_amount_90d"],
)


class _FakeXGB:
    """Stand-in XGBClassifier returning fixed class probabilities."""

    def __init__(self, positive_probs):
        self._p = positive_probs
        self.seen_columns = None

    def predict_proba(self, frame):
        self.seen_columns = list(frame.columns)
        # Two-column [P(legit), P(fraud)] proba matrix.
        return np.array([[1 - p, p] for p in self._p])


def test_predict_returns_positive_class_probability():
    """predict() returns P(fraud) per instance in a {"predictions": [...]} body."""
    model = FraudPredictor("fraud-predictor", CONFIG)
    model._model = _FakeXGB([0.12, 0.63])
    out = model.predict({"instances": [[3, 90], [6, 195]]})
    assert out["predictions"] == [0.12, 0.63]


def test_predict_passes_features_in_config_order():
    """The DataFrame handed to the model uses the configured feature column order."""
    model = FraudPredictor("fraud-predictor", CONFIG)
    fake = _FakeXGB([0.5])
    model._model = fake
    model.predict({"instances": [[3, 90]]})
    assert fake.seen_columns == ["total_orders_90d", "total_amount_90d"]


def test_load_pulls_from_mlflow_registry(monkeypatch):
    """load() sets the tracking URI, loads the configured URI, and marks ready."""
    import mlflow.xgboost  # ensure the flavor submodule exists before patching

    calls = {}
    sentinel = _FakeXGB([0.9])
    monkeypatch.setattr(
        "mlflow.set_tracking_uri", lambda uri: calls.__setitem__("uri", uri)
    )
    monkeypatch.setattr(
        "mlflow.xgboost.load_model",
        lambda uri: calls.__setitem__("model_uri", uri) or sentinel,
    )

    model = FraudPredictor("fraud-predictor", CONFIG)
    assert model.ready is False
    model.load()

    assert calls["uri"] == "http://mlflow:5000"
    assert calls["model_uri"] == "models:/fraud-xgboost/1"
    assert model.loaded_uri == "models:/fraud-xgboost/1"
    assert model.ready is True
    assert model._model is sentinel
