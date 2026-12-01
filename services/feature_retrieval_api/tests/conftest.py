"""Shared pytest fixtures for the Feature Retrieval API tests.

The FastAPI app is exercised through Starlette's ``TestClient`` with the Feast and
inference dependencies replaced by in-memory fakes, so the unit tests need no live
Redis/Postgres/KServe.
"""

from typing import Any

import pytest
from fastapi.testclient import TestClient

from feature_retrieval_api.main import app


class FakeFeatureService:
    """In-memory stand-in for :class:`FeatureService`.

    Args:
        store: customer_id -> feature dict. Missing ids yield all-null features.
        ready_error: if set, ``ready()`` raises it (simulates an unreachable store).
        get_error: if set, ``get_features()`` raises it (simulates a read failure).
    """

    def __init__(
        self,
        store: dict[str, dict[str, Any]] | None = None,
        ready_error: Exception | None = None,
        get_error: Exception | None = None,
    ) -> None:
        self._store = store or {}
        self._ready_error = ready_error
        self._get_error = get_error

    async def get_features(self, customer_id: str) -> tuple[dict[str, Any], bool]:
        if self._get_error is not None:
            raise self._get_error
        row = self._store.get(customer_id)
        if row is None:
            return {"total_orders_90d": None, "total_amount_90d": None}, False
        return dict(row), True

    async def ready(self) -> None:
        if self._ready_error is not None:
            raise self._ready_error


class FakeInferenceClient:
    """In-memory stand-in for :class:`InferenceClient`."""

    def __init__(
        self,
        enabled: bool = False,
        score: float | None = None,
        error: Exception | None = None,
    ) -> None:
        self._enabled = enabled
        self._score = score
        self._error = error

    @property
    def enabled(self) -> bool:
        return self._enabled

    async def predict(self, features: dict[str, Any]) -> float | None:
        if self._error is not None:
            raise self._error
        return self._score


@pytest.fixture
def make_client():
    """Return a factory that builds a TestClient with injected fakes."""

    def _factory(
        feature_service: FakeFeatureService | None = None,
        inference: FakeInferenceClient | None = None,
    ) -> TestClient:
        client = TestClient(app)
        client.__enter__()  # run lifespan (sets real, connection-free clients)
        app.state.feature_service = feature_service or FakeFeatureService()
        app.state.inference = inference or FakeInferenceClient()
        return client

    return _factory
