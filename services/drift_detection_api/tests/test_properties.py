"""Property-based idempotency & invariant tests for the PSI core.

Idempotency testing via property-based testing (hypothesis) —
"e.g. model prediction consistency across runs". PSI scoring is the drift service's
prediction: given the same observations it must always return the same drift verdict,
regardless of input order or repeated evaluation. These tests use ``hypothesis`` to
generate many observation batches and assert the mathematical invariants of PSI plus
the idempotency of :meth:`DriftDetector.detect_sync`.
"""

from __future__ import annotations

import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from tests.conftest import build_detector

# A proportion vector of length 4 (matches the amount feature's 4 bins), each entry a
# small positive float so PSI's log is always defined.
_proportions = st.lists(
    st.floats(min_value=1e-3, max_value=1.0, allow_nan=False, allow_infinity=False),
    min_size=4,
    max_size=4,
).map(lambda xs: np.asarray(xs, dtype=float))

# A batch of observations over the two monitored features.
_observation = st.fixed_dictionaries(
    {
        "total_orders_90d": st.floats(
            min_value=0, max_value=50, allow_nan=False, allow_infinity=False
        ),
        "total_amount_90d": st.floats(
            min_value=0, max_value=5000, allow_nan=False, allow_infinity=False
        ),
    }
)
_batch = st.lists(_observation, min_size=1, max_size=200)


@given(vec=_proportions)
def test_psi_self_comparison_is_zero(vec: np.ndarray) -> None:
    """PSI of any distribution against itself is 0 (invariant)."""
    detector = build_detector()
    assert detector.psi(vec, vec) == 0.0


@given(expected=_proportions, observed=_proportions)
def test_psi_is_non_negative(expected: np.ndarray, observed: np.ndarray) -> None:
    """PSI is always >= 0 for any pair of (smoothed) proportion vectors."""
    detector = build_detector()
    assert detector.psi(expected, observed) >= -1e-12


@given(expected=_proportions, observed=_proportions)
def test_psi_is_symmetric(expected: np.ndarray, observed: np.ndarray) -> None:
    """PSI is symmetric: swapping expected/observed yields the same value."""
    detector = build_detector()
    forward = detector.psi(expected, observed)
    backward = detector.psi(observed, expected)
    assert forward == pytest.approx(backward, abs=1e-9)


@settings(suppress_health_check=[HealthCheck.function_scoped_fixture], deadline=None)
@given(batch=_batch)
def test_detect_is_idempotent(batch: list[dict[str, float]]) -> None:
    """Scoring the same batch twice yields byte-identical drift verdicts.

    This is the "prediction consistency across runs" property: the detector holds no
    mutable state, so repeated evaluation must be deterministic.
    """
    detector = build_detector()
    first_results, first_any, first_worst = detector.detect_sync(batch)
    second_results, second_any, second_worst = detector.detect_sync(batch)

    assert first_any == second_any
    assert first_worst == second_worst
    assert [r.model_dump() for r in first_results] == [
        r.model_dump() for r in second_results
    ]


@given(batch=_batch, perm_seed=st.integers(min_value=0, max_value=2**32 - 1))
def test_detect_is_order_invariant(batch: list[dict[str, float]], perm_seed: int) -> None:
    """PSI depends only on the value distribution, not the order of observations."""
    detector = build_detector()
    shuffled = list(batch)
    np.random.default_rng(perm_seed).shuffle(shuffled)

    base = {r.feature: r.psi for r in detector.detect_sync(batch)[0]}
    reordered = {r.feature: r.psi for r in detector.detect_sync(shuffled)[0]}
    assert base == reordered
