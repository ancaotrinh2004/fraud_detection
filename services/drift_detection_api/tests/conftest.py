"""Shared pytest fixtures for the Drift Detection API tests.

The FastAPI app is exercised through Starlette's ``TestClient`` with a real
:class:`DriftDetector` built from a small in-memory reference profile, so the unit
tests need no baked JSON file or database.
"""

import pytest
from fastapi.testclient import TestClient

from drift_detection_api.drift import DriftDetector
from drift_detection_api.main import app
from drift_detection_api.reference import FeatureBins, ReferenceProfile

#: Compact reference profile: one integer-style feature + one continuous feature.
#: total_orders_90d: 3 bins (<2, [2,4), >=4) each ~1/3.
#: total_amount_90d: 4 equal-frequency bins (25% each).
REFERENCE = ReferenceProfile(
    source="test-fixture",
    n_reference=300,
    features={
        "total_orders_90d": FeatureBins(
            bin_edges=[2.0, 4.0],
            expected_proportions=[1 / 3, 1 / 3, 1 / 3],
        ),
        "total_amount_90d": FeatureBins(
            bin_edges=[50.0, 100.0, 150.0],
            expected_proportions=[0.25, 0.25, 0.25, 0.25],
        ),
    },
)


def build_detector(
    profile: ReferenceProfile = REFERENCE,
    features: list[str] | None = None,
) -> DriftDetector:
    """Build a DriftDetector over the fixture profile with default thresholds."""
    return DriftDetector(
        profile=profile,
        features=features or ["total_orders_90d", "total_amount_90d"],
        psi_warn=0.1,
        psi_alert=0.25,
        epsilon=1e-6,
    )


@pytest.fixture
def detector() -> DriftDetector:
    """A ready-to-use detector over the fixture reference profile."""
    return build_detector()


@pytest.fixture
def make_client():
    """Return a factory that builds a TestClient with an injected detector."""

    def _factory(detector: DriftDetector | None = None) -> TestClient:
        client = TestClient(app)
        client.__enter__()  # run lifespan (loads the baked profile)
        det = detector or build_detector()
        client.app.state.detector = det
        client.app.state.profile = det._profile  # noqa: SLF001 - test wiring
        return client

    return _factory
