"""Unit tests for the PSI drift-detection core.

Exercises the pure scoring logic against the in-memory fixture profile — no HTTP,
no infra.
"""

import numpy as np
import pytest

from drift_detection_api.models import (
    STATUS_MODERATE,
    STATUS_NO_DATA,
    STATUS_SIGNIFICANT,
    STATUS_STABLE,
)
from tests.conftest import build_detector


def test_psi_identical_distributions_is_zero(detector):
    """PSI of a distribution against itself is 0."""
    vec = np.array([0.25, 0.25, 0.25, 0.25])
    assert detector.psi(vec, vec) == pytest.approx(0.0, abs=1e-9)


def test_psi_is_positive_when_shifted(detector):
    """A shifted distribution yields a strictly positive PSI."""
    expected = np.array([0.25, 0.25, 0.25, 0.25])
    observed = np.array([0.70, 0.20, 0.05, 0.05])
    assert detector.psi(expected, observed) > 0.25


def test_psi_clips_zero_bins_to_finite(detector):
    """An empty bin on either side stays finite thanks to epsilon smoothing.

    Without the epsilon lower-clip on both proportion vectors, a zero bin makes
    ``log`` diverge to +/-inf and PSI blows up — this pins that clip down.
    """
    zero_expected = detector.psi(np.array([0.0, 0.5, 0.5]), np.array([0.3, 0.3, 0.4]))
    zero_observed = detector.psi(np.array([0.3, 0.3, 0.4]), np.array([0.0, 0.5, 0.5]))
    assert np.isfinite(zero_expected) and zero_expected > 0
    assert np.isfinite(zero_observed) and zero_observed > 0


def test_status_thresholds_are_inclusive(detector):
    """A PSI exactly on a threshold takes the higher severity (>= boundaries)."""
    assert detector._status(0.25) == STATUS_SIGNIFICANT  # == psi_alert
    assert detector._status(0.1) == STATUS_MODERATE  # == psi_warn
    assert detector._status(0.099999) == STATUS_STABLE  # just below warn
    assert detector._status(0.249999) == STATUS_MODERATE  # just below alert


def test_detect_no_drift_when_matching_reference(detector):
    """Observations matching the reference proportions score as stable.

    12 rows = LCM(3 order-bins, 4 amount-bins): 4 per order-bin (1/3 each) and 3 per
    amount-bin (1/4 each), so both observed distributions equal the reference -> PSI 0.
    """
    order_vals = [1, 1, 1, 1, 3, 3, 3, 3, 5, 5, 5, 5]  # bins: <2, [2,4), >=4
    amount_vals = [25, 75, 125, 175] * 3  # bins: <50, [50,100), [100,150), >=150
    obs = [
        {"total_orders_90d": o, "total_amount_90d": a}
        for o, a in zip(order_vals, amount_vals)
    ]
    results, any_drift, worst = detector.detect_sync(obs)
    assert any_drift is False
    assert worst == STATUS_STABLE
    assert {r.feature for r in results} == {"total_orders_90d", "total_amount_90d"}


def test_detect_significant_drift_when_collapsed(detector):
    """All mass in one bin is significant drift (PSI well above alert)."""
    obs = [{"total_orders_90d": 1} for _ in range(50)]
    results, any_drift, worst = detector.detect_sync(obs)
    assert any_drift is True
    assert worst == STATUS_SIGNIFICANT
    orders = next(r for r in results if r.feature == "total_orders_90d")
    assert orders.status == STATUS_SIGNIFICANT
    assert orders.drifted is True
    assert orders.n_samples == 50


def test_detect_no_data_when_feature_absent(detector):
    """A monitored feature missing from every observation reports no_data."""
    obs = [{"total_orders_90d": 3} for _ in range(10)]
    results, _, _ = detector.detect_sync(obs)
    amount = next(r for r in results if r.feature == "total_amount_90d")
    assert amount.status == STATUS_NO_DATA
    assert amount.n_samples == 0
    assert amount.drifted is False
    assert amount.psi == 0.0


def test_detect_psi_is_rounded_deterministically(detector):
    """A fixed mixed batch produces an exact, 6-dp-rounded PSI (pins rounding)."""
    order_vals = [1] * 30 + [3] * 15 + [5] * 5
    obs = [{"total_orders_90d": v} for v in order_vals]
    results, _, _ = detector.detect_sync(obs)
    orders = next(r for r in results if r.feature == "total_orders_90d")
    assert orders.psi == pytest.approx(0.441182, abs=1e-6)
    # a genuinely fractional PSI — guards against rounding it away to an int.
    assert orders.psi != round(orders.psi)


def test_none_values_are_ignored(detector):
    """Explicit None feature values are skipped, not counted as a bin."""
    obs = [
        {"total_orders_90d": 3, "total_amount_90d": None},
        {"total_orders_90d": 3, "total_amount_90d": 75},
    ]
    results, _, _ = detector.detect_sync(obs)
    amount = next(r for r in results if r.feature == "total_amount_90d")
    assert amount.n_samples == 1


def test_tail_values_clamp_into_outer_bins(detector):
    """Values beyond the outer edges fall into the first/last bin (no crash)."""
    obs = [
        {"total_amount_90d": -999},   # below the first edge -> bin 0
        {"total_amount_90d": 10_000},  # above the last edge -> final bin
    ]
    results, _, _ = detector.detect_sync(obs)
    amount = next(r for r in results if r.feature == "total_amount_90d")
    assert amount.n_samples == 2


def test_unmonitored_feature_is_filtered_out():
    """Features not present in the profile are dropped at construction."""
    det = build_detector(features=["total_orders_90d", "does_not_exist"])
    results, _, _ = det.detect_sync([{"total_orders_90d": 3}])
    assert {r.feature for r in results} == {"total_orders_90d"}


def test_ready_raises_when_no_valid_feature():
    """readiness fails when no configured feature is backed by the profile."""
    det = build_detector(features=["nope"])
    with pytest.raises(RuntimeError) as exc:
        det.ready()
    assert str(exc.value) == "no monitored feature is present in the reference profile"


async def test_detect_async_matches_sync(detector):
    """The async wrapper returns exactly what the sync path computes."""
    obs = [{"total_orders_90d": 1, "total_amount_90d": 25} for _ in range(20)]
    async_results, async_any, async_worst = await detector.detect(obs)
    sync_results, sync_any, sync_worst = detector.detect_sync(obs)
    assert async_any == sync_any
    assert async_worst == sync_worst
    assert [r.model_dump() for r in async_results] == [
        r.model_dump() for r in sync_results
    ]


def test_feature_bins_reject_mismatched_lengths():
    """FeatureBins requires len(expected_proportions) == len(bin_edges) + 1."""
    from drift_detection_api.reference import FeatureBins

    with pytest.raises(ValueError):
        FeatureBins(bin_edges=[1.0, 2.0], expected_proportions=[0.5, 0.5])


def test_reference_load_rejects_empty_profile(tmp_path):
    """Loading a profile with no features raises ValueError."""
    from drift_detection_api.reference import ReferenceProfile

    path = tmp_path / "empty.json"
    path.write_text('{"source": "x", "n_reference": 0, "features": {}}')
    with pytest.raises(ValueError):
        ReferenceProfile.load(path)


def test_reference_load_roundtrip(tmp_path):
    """A well-formed profile loads and exposes its features."""
    from drift_detection_api.reference import ReferenceProfile

    path = tmp_path / "profile.json"
    path.write_text(
        '{"source": "gold.t", "n_reference": 5, "features": '
        '{"f": {"bin_edges": [1.0], "expected_proportions": [0.5, 0.5]}}}'
    )
    profile = ReferenceProfile.load(path)
    assert profile.feature_names == ["f"]
    assert profile.summary() == {"f": 2}
    assert profile.bins("missing") is None
