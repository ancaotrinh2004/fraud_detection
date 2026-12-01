"""Reference distribution profile used as the PSI baseline.

The profile is a small JSON artifact built once from the offline gold feature table
(``scripts/build_reference_profile.py``) and baked into the image. For each monitored
feature it stores the interior histogram ``bin_edges`` (cut points; the outer bins are
open-ended and clamp the tails) and the ``expected_proportions`` observed on the
training population. Keeping the baseline as data — not a live query — makes the API
self-contained and its scoring reproducible.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class FeatureBins:
    """Reference histogram for a single feature."""

    #: Interior cut points; ``len(expected_proportions) == len(bin_edges) + 1``.
    bin_edges: list[float]
    #: Reference proportion of mass in each bin (sums to ~1).
    expected_proportions: list[float]

    def __post_init__(self) -> None:
        if len(self.expected_proportions) != len(self.bin_edges) + 1:
            raise ValueError(
                "expected_proportions must have len(bin_edges) + 1 entries "
                f"(got {len(self.expected_proportions)} vs {len(self.bin_edges)} edges)"
            )


class ReferenceProfile:
    """In-memory reference profile loaded from the baked JSON artifact."""

    def __init__(
        self, source: str, n_reference: int, features: dict[str, FeatureBins]
    ) -> None:
        self.source = source
        self.n_reference = n_reference
        self._features = features

    @classmethod
    def load(cls, path: str | Path) -> ReferenceProfile:
        """Load and validate a reference profile from ``path``."""
        data = json.loads(Path(path).read_text())
        features = {
            name: FeatureBins(
                bin_edges=[float(e) for e in spec["bin_edges"]],
                expected_proportions=[float(p) for p in spec["expected_proportions"]],
            )
            for name, spec in data["features"].items()
        }
        if not features:
            raise ValueError("reference profile has no features")
        return cls(
            source=data.get("source", "unknown"),
            n_reference=int(data.get("n_reference", 0)),
            features=features,
        )

    @property
    def feature_names(self) -> list[str]:
        """Names of the features covered by this profile."""
        return list(self._features)

    def bins(self, feature: str) -> FeatureBins | None:
        """Return the reference bins for ``feature`` (or None if unmonitored)."""
        return self._features.get(feature)

    def summary(self) -> dict[str, int]:
        """Feature name -> number of reference bins (for GET /reference)."""
        return {name: len(fb.expected_proportions) for name, fb in self._features.items()}
