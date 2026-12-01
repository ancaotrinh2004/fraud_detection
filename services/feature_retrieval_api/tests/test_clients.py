"""Unit tests for the Feast and inference client wrappers (mocked, no live infra)."""

import httpx
import pytest

from feature_retrieval_api import inference as inference_module
from feature_retrieval_api.feast_client import FeatureService
from feature_retrieval_api.inference import InferenceClient

# --- InferenceClient ----------------------------------------------------------


async def test_inference_disabled_returns_none():
    """No URL configured -> disabled and predict() short-circuits to None."""
    client = InferenceClient(url=None, feature_order=["a"], timeout_s=1.0)
    assert client.enabled is False
    assert await client.predict({"a": 1.0}) is None


async def test_inference_missing_feature_returns_none():
    """A null required feature skips the call (returns None)."""
    client = InferenceClient(url="http://kserve/predict", feature_order=["a", "b"])
    assert await client.predict({"a": 1.0, "b": None}) is None


async def test_inference_posts_and_parses(monkeypatch):
    """Enabled client posts KServe v1 payload and parses predictions[0]."""
    captured = {}

    class _Resp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"predictions": [0.73]}

    class _Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def post(self, url, json):
            captured["url"] = url
            captured["json"] = json
            return _Resp()

    monkeypatch.setattr(inference_module.httpx, "AsyncClient", _Client)
    client = InferenceClient(
        url="http://kserve/v1/models/fraud:predict", feature_order=["x", "y"]
    )
    score = await client.predict({"x": 10, "y": 2.5})
    assert score == 0.73
    assert captured["json"] == {"instances": [[10, 2.5]]}
    assert captured["url"].endswith(":predict")


async def test_inference_http_error_propagates(monkeypatch):
    """A non-2xx response raises (the caller decides how to degrade)."""

    class _Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def post(self, url, json):
            raise httpx.ConnectError("refused")

    monkeypatch.setattr(inference_module.httpx, "AsyncClient", _Client)
    client = InferenceClient(url="http://kserve/predict", feature_order=["x"])
    with pytest.raises(httpx.ConnectError):
        await client.predict({"x": 1})


# --- FeatureService -----------------------------------------------------------


class _FakeResp:
    def __init__(self, columns):
        self._columns = columns

    def to_dict(self):
        return self._columns


class _FakeStore:
    def __init__(self, columns):
        self._columns = columns
        self.listed = False

    def get_online_features(self, features, entity_rows):
        return _FakeResp(self._columns)

    def list_feature_views(self):
        self.listed = True
        return []


def _service_with(store: _FakeStore) -> FeatureService:
    svc = FeatureService(
        repo_path="unused",
        feature_refs=["v:total_orders_90d", "v:total_amount_90d"],
        entity_key="customer_id",
    )
    svc._store = store  # inject fake, bypass lazy Feast import
    return svc


async def test_feature_service_found_excludes_entity_key():
    """The entity key is dropped and found=True when any value is present."""
    store = _FakeStore(
        {"customer_id": ["7"], "total_orders_90d": [5], "total_amount_90d": [None]}
    )
    svc = _service_with(store)
    features, found = await svc.get_features("CUST_7")
    assert "customer_id" not in features
    assert features == {"total_orders_90d": 5, "total_amount_90d": None}
    assert found is True


async def test_feature_service_not_found_when_all_null():
    """found=False when every feature value is null (no materialized row)."""
    store = _FakeStore(
        {"customer_id": ["9"], "total_orders_90d": [None], "total_amount_90d": [None]}
    )
    svc = _service_with(store)
    features, found = await svc.get_features("CUST_9")
    assert found is False


async def test_feature_service_ready_calls_list_feature_views():
    """ready() pings the store via list_feature_views()."""
    store = _FakeStore({"customer_id": ["1"], "total_orders_90d": [1]})
    svc = _service_with(store)
    await svc.ready()
    assert store.listed is True
