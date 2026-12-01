"""Unit tests for the Feature Retrieval API routes.

Uses fixtures + fakes (no live infra). Includes equivalence-partition / boundary
cases on ``customer_id`` (empty rejected, 1 char is the valid lower bound, over the
max length rejected).
"""

import pytest

from feature_retrieval_api.models import MAX_ID_LEN
from tests.conftest import FakeFeatureService, FakeInferenceClient

CUSTOMER = {"total_orders_90d": 12, "total_amount_90d": 340.5}


def test_healthz_is_ok(make_client):
    """Liveness returns 200 without touching any dependency."""
    client = make_client()
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_readyz_ok_when_store_reachable(make_client):
    """Readiness returns 200 when the feature store responds."""
    client = make_client(feature_service=FakeFeatureService(store={"CUST_1": CUSTOMER}))
    resp = client.get("/readyz")
    assert resp.status_code == 200


def test_readyz_503_when_store_unreachable(make_client):
    """Readiness returns 503 when the feature store raises."""
    client = make_client(
        feature_service=FakeFeatureService(ready_error=RuntimeError("redis down"))
    )
    resp = client.get("/readyz")
    assert resp.status_code == 503
    assert "not ready" in resp.json()["detail"]


def test_get_features_found(make_client):
    """A materialized customer returns its features with found=true."""
    client = make_client(
        feature_service=FakeFeatureService(store={"CUST_1001": CUSTOMER})
    )
    resp = client.get("/features/CUST_1001")
    assert resp.status_code == 200
    body = resp.json()
    assert body["customer_id"] == "CUST_1001"
    assert body["found"] is True
    assert body["features"]["total_orders_90d"] == 12


def test_get_features_not_found(make_client):
    """An unknown customer returns null features with found=false."""
    client = make_client(feature_service=FakeFeatureService(store={}))
    resp = client.get("/features/CUST_9999")
    assert resp.status_code == 200
    assert resp.json()["found"] is False


def test_get_features_read_failure_is_503(make_client):
    """A backend read error surfaces as 503, not 500."""
    client = make_client(
        feature_service=FakeFeatureService(get_error=RuntimeError("timeout"))
    )
    resp = client.get("/features/CUST_1")
    assert resp.status_code == 503


def test_get_features_too_long_id_rejected(make_client):
    """Boundary: an id over MAX_ID_LEN fails validation (422)."""
    client = make_client()
    resp = client.get("/features/" + "C" * (MAX_ID_LEN + 1))
    assert resp.status_code == 422


def test_get_features_single_char_is_valid_boundary(make_client):
    """Boundary: a 1-char id is the smallest accepted key."""
    client = make_client(feature_service=FakeFeatureService(store={"C": CUSTOMER}))
    resp = client.get("/features/C")
    assert resp.status_code == 200


def test_predict_with_inference(make_client):
    """When inference is enabled and features exist, a probability is returned."""
    client = make_client(
        feature_service=FakeFeatureService(store={"CUST_1": CUSTOMER}),
        inference=FakeInferenceClient(enabled=True, score=0.87),
    )
    resp = client.post("/predict", json={"customer_id": "CUST_1"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["prediction"] == 0.87
    assert body["is_fraud"] is True
    assert body["inference_available"] is True


def test_predict_below_threshold_not_fraud(make_client):
    """A score under 0.5 classifies as not fraud."""
    client = make_client(
        feature_service=FakeFeatureService(store={"CUST_1": CUSTOMER}),
        inference=FakeInferenceClient(enabled=True, score=0.2),
    )
    body = client.post("/predict", json={"customer_id": "CUST_1"}).json()
    assert body["is_fraud"] is False


def test_predict_without_inference_returns_features_only(make_client):
    """With inference disabled, features are returned and inference_available=false."""
    client = make_client(
        feature_service=FakeFeatureService(store={"CUST_1": CUSTOMER}),
        inference=FakeInferenceClient(enabled=False),
    )
    body = client.post("/predict", json={"customer_id": "CUST_1"}).json()
    assert body["inference_available"] is False
    assert body["prediction"] is None
    assert body["features"]["total_orders_90d"] == 12


def test_predict_inference_error_degrades_gracefully(make_client):
    """An inference failure never 500s; features still return."""
    client = make_client(
        feature_service=FakeFeatureService(store={"CUST_1": CUSTOMER}),
        inference=FakeInferenceClient(enabled=True, error=RuntimeError("kserve 500")),
    )
    resp = client.post("/predict", json={"customer_id": "CUST_1"})
    assert resp.status_code == 200
    assert resp.json()["inference_available"] is False


def test_predict_unknown_customer_skips_inference(make_client):
    """No online features -> no inference attempted."""
    client = make_client(
        feature_service=FakeFeatureService(store={}),
        inference=FakeInferenceClient(enabled=True, score=0.9),
    )
    body = client.post("/predict", json={"customer_id": "CUST_5"}).json()
    assert body["found"] is False
    assert body["inference_available"] is False


@pytest.mark.parametrize("customer_id", ["", "C" * (MAX_ID_LEN + 1)])
def test_predict_invalid_id_rejected(make_client, customer_id):
    """EP/boundary: empty or over-length ids in the body fail validation (422)."""
    client = make_client()
    resp = client.post("/predict", json={"customer_id": customer_id})
    assert resp.status_code == 422


def test_metrics_endpoint_exposes_prometheus(make_client):
    """Observability: /metrics serves Prometheus request counters."""
    client = make_client(feature_service=FakeFeatureService(store={"CUST_1": CUSTOMER}))
    client.get("/features/CUST_1")
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert "http_requests_total" in resp.text
