"""Population Stability Index (PSI) drift detection.

PSI compares the distribution of a feature in the current window against a reference
baseline::

    PSI = Σ_i (obs_i - exp_i) * ln(obs_i / exp_i)

where ``exp_i`` / ``obs_i`` are the reference / observed proportions in bin ``i``.
Both proportions are Laplace-smoothed by a small epsilon so empty bins never blow up
the logarithm. The standard interpretation is: < 0.1 stable, 0.1-0.25 a moderate
shift, >= 0.25 significant drift. Scoring is pure NumPy and CPU-bound, so the public
API runs it in a worker thread to keep the event loop free.
"""

from __future__ import annotations

import asyncio

import numpy as np

from .models import (
    STATUS_MODERATE,
    STATUS_NO_DATA,
    STATUS_SIGNIFICANT,
    STATUS_STABLE,
    FeatureDrift,
)
from .reference import FeatureBins, ReferenceProfile

#: Rank of statuses for computing the worst status across features.
_STATUS_RANK = {
    STATUS_NO_DATA: 0,
    STATUS_STABLE: 1,
    STATUS_MODERATE: 2,
    STATUS_SIGNIFICANT: 3,
}


class DriftDetector:
    """Score current observations against a reference profile using PSI."""

    def __init__(
        self,
        profile: ReferenceProfile,
        features: list[str],
        psi_warn: float,
        psi_alert: float,
        epsilon: float,
    ) -> None:
        """Configure the detector.

        Args:
            profile: The baked reference distribution profile.
            features: Feature names to monitor (subset of the profile's features).
            psi_warn: PSI at/above which a feature is flagged as a moderate shift.
            psi_alert: PSI at/above which a feature is flagged as significant drift.
            epsilon: Laplace smoothing added to every bin proportion.
        """
        self._profile = profile
        # Only monitor features that actually exist in the reference profile.
        self._features = [f for f in features if profile.bins(f) is not None]
        self._psi_warn = psi_warn
        self._psi_alert = psi_alert
        self._epsilon = epsilon

    def ready(self) -> None:
        """Readiness check: at least one monitored feature has a reference.

        Raises:
            RuntimeError: if no configured feature is backed by the profile.
        """
        if not self._features:
            raise RuntimeError(
                "no monitored feature is present in the reference profile"
            )

    def _observed_proportions(self, values: np.ndarray, bins: FeatureBins) -> np.ndarray:
        """Bucket ``values`` into the reference bins and return proportions.

        ``np.digitize`` assigns values below the first edge to bin 0 and values at or
        above the last edge to the final bin, so the open-ended tails are clamped.
        """
        counts = np.bincount(
            np.digitize(values, bins.bin_edges),
            minlength=len(bins.expected_proportions),
        )
        return counts / counts.sum()

    def psi(self, expected: np.ndarray, observed: np.ndarray) -> float:
        """Return the PSI between two proportion vectors (epsilon-smoothed)."""
        exp = np.clip(expected, self._epsilon, None)
        obs = np.clip(observed, self._epsilon, None)
        return float(np.sum((obs - exp) * np.log(obs / exp)))

    def _status(self, psi_value: float) -> str:
        """Map a PSI value to a drift status label."""
        if psi_value >= self._psi_alert:
            return STATUS_SIGNIFICANT
        if psi_value >= self._psi_warn:
            return STATUS_MODERATE
        return STATUS_STABLE

    def _score_feature(
        self, feature: str, observations: list[dict[str, float]]
    ) -> FeatureDrift:
        """Compute the PSI drift result for a single feature."""
        bins = self._profile.bins(feature)
        assert bins is not None  # guaranteed by __init__ filtering
        values = np.array(
            [obs[feature] for obs in observations if obs.get(feature) is not None],
            dtype=float,
        )
        if values.size == 0:
            return FeatureDrift(
                feature=feature, psi=0.0, status=STATUS_NO_DATA, drifted=False,
                n_samples=0,
            )
        observed = self._observed_proportions(values, bins)
        expected = np.asarray(bins.expected_proportions, dtype=float)
        psi_value = self.psi(expected, observed)
        status = self._status(psi_value)
        return FeatureDrift(
            feature=feature,
            psi=round(psi_value, 6),
            status=status,
            drifted=status == STATUS_SIGNIFICANT,
            n_samples=int(values.size),
        )

    def detect_sync(
        self, observations: list[dict[str, float]]
    ) -> tuple[list[FeatureDrift], bool, str]:
        """Score every monitored feature; return (results, any_drift, worst_status)."""
        results = [self._score_feature(f, observations) for f in self._features]
        worst = max(results, key=lambda r: _STATUS_RANK[r.status]).status
        any_drift = any(r.drifted for r in results)
        return results, any_drift, worst

    async def detect(
        self, observations: list[dict[str, float]]
    ) -> tuple[list[FeatureDrift], bool, str]:
        """Async wrapper around :meth:`detect_sync` (runs off the event loop)."""
        return await asyncio.to_thread(self.detect_sync, observations)
