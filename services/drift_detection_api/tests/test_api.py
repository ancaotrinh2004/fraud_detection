"""Unit tests for the Drift Detection API routes.

Uses fixtures + a real detector over an in-memory profile (no baked JSON, no infra).
Includes equivalence-partition / boundary cases on the batch size (empty batch
rejected, 1 observation is the valid lower bound, over MAX_OBSERVATIONS rejected).
"""

import pytest
from pydantic import ValidationError

from drift_detection_api.models import (
    MAX_OBSERVATIONS,
    STATUS_SIGNIFICANT,
    STATUS_STABLE,
    DriftRequest,
)
from tests.conftest import build_detector


def test_healthz_is_ok(make_client):
    """Liveness returns 200 without touching the reference profile."""
    client = make_client()
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_readyz_ok_when_profile_loaded(make_client):
    """Readiness returns 200 when the detector has monitored features."""
    client = make_client()
    resp = client.get("/readyz")
    assert resp.status_code == 200


def test_readyz_503_when_no_valid_feature(make_client):
    """Readiness returns 503 when no configured feature is in the profile."""
    client = make_client(detector=build_detector(features=["nope"]))
    resp = client.get("/readyz")
    assert resp.status_code == 503
    assert "not ready" in resp.json()["detail"]


def test_reference_summary(make_client):
    """GET /reference reports the profile source and per-feature bin counts."""
    client = make_client()
    body = client.get("/reference").json()
    assert body["source"] == "test-fixture"
    assert body["features"]["total_orders_90d"] == 3
    assert body["features"]["total_amount_90d"] == 4


def test_drift_stable_batch(make_client):
    """A batch matching the reference proportions reports stable / no drift."""
    client = make_client()
    order_vals = [1, 1, 1, 1, 3, 3, 3, 3, 5, 5, 5, 5]
    amount_vals = [25, 75, 125, 175] * 3
    obs = [
        {"total_orders_90d": o, "total_amount_90d": a}
        for o, a in zip(order_vals, amount_vals)
    ]
    body = client.post("/drift", json={"observations": obs}).json()
    assert body["n_observations"] == 12
    assert body["drifted"] is False
    assert body["status"] == STATUS_STABLE


def test_drift_significant_batch(make_client):
    """A collapsed distribution reports significant drift."""
    client = make_client()
    obs = [{"total_orders_90d": 1} for _ in range(40)]
    body = client.post("/drift", json={"observations": obs}).json()
    assert body["drifted"] is True
    assert body["status"] == STATUS_SIGNIFICANT
    orders = next(f for f in body["features"] if f["feature"] == "total_orders_90d")
    assert orders["psi"] > 0.25


def test_drift_single_observation_is_valid_boundary(make_client):
    """Boundary: a 1-observation batch is the smallest accepted request."""
    client = make_client()
    resp = client.post("/drift", json={"observations": [{"total_orders_90d": 3}]})
    assert resp.status_code == 200
    assert resp.json()["n_observations"] == 1


def test_drift_empty_batch_rejected(make_client):
    """EP/boundary: an empty batch fails validation (422)."""
    client = make_client()
    resp = client.post("/drift", json={"observations": []})
    assert resp.status_code == 422


def test_drift_scoring_error_is_500(make_client, monkeypatch):
    """An unexpected scoring failure surfaces as 500, not an unhandled crash."""
    client = make_client()

    async def boom(_observations):
        raise RuntimeError("numpy exploded")

    monkeypatch.setattr(client.app.state.detector, "detect", boom)
    resp = client.post("/drift", json={"observations": [{"total_orders_90d": 3}]})
    assert resp.status_code == 500


@pytest.mark.parametrize("size", [0, MAX_OBSERVATIONS + 1])
def test_request_batch_size_bounds(size):
    """EP/boundary at the model level: empty and over-max batches are invalid."""
    with pytest.raises(ValidationError):
        DriftRequest(observations=[{} for _ in range(size)])


def test_request_lower_boundary_is_accepted():
    """Boundary: exactly one observation is accepted at the model level."""
    req = DriftRequest(observations=[{"total_orders_90d": 3}])
    assert len(req.observations) == 1


def test_metrics_endpoint_exposes_prometheus(make_client):
    """Observability: /metrics serves Prometheus request counters."""
    client = make_client()
    client.get("/reference")
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert "http_requests_total" in resp.text
