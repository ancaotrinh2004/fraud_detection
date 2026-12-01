"""Tests for MLflow model-URI resolution (version vs alias selection)."""

from inference_predictor.config import PredictorConfig, get_config

BASE = dict(
    tracking_uri="http://mlflow:5000",
    registry_name="fraud-xgboost",
    features=["total_orders_90d", "total_amount_90d"],
)


def test_model_uri_by_version():
    """A version resolves to models:/<name>/<version>."""
    cfg = PredictorConfig(model_version="3", model_alias=None, **BASE)
    assert cfg.model_uri == "models:/fraud-xgboost/3"


def test_model_uri_alias_takes_precedence():
    """An alias wins over a version (promote by moving the alias)."""
    cfg = PredictorConfig(model_version="3", model_alias="champion", **BASE)
    assert cfg.model_uri == "models:/fraud-xgboost@champion"


def test_model_uri_defaults_to_latest():
    """With neither version nor alias, the latest version is served."""
    cfg = PredictorConfig(model_version=None, model_alias=None, **BASE)
    assert cfg.model_uri == "models:/fraud-xgboost/latest"


def test_get_config_reads_env(monkeypatch):
    """get_config() builds the config from INF_ environment variables."""
    monkeypatch.setenv("INF_MLFLOW_TRACKING_URI", "http://mlflow.test:5000")
    monkeypatch.setenv("INF_MODEL_REGISTRY_NAME", "fraud-xgboost")
    monkeypatch.setenv("INF_MODEL_VERSION", "2")
    monkeypatch.setenv("INF_FEATURES", "total_orders_90d, total_amount_90d")
    monkeypatch.delenv("INF_MODEL_ALIAS", raising=False)
    cfg = get_config()
    assert cfg.tracking_uri == "http://mlflow.test:5000"
    assert cfg.model_uri == "models:/fraud-xgboost/2"
    assert cfg.features == ["total_orders_90d", "total_amount_90d"]
