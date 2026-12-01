"""Pydantic request/response schemas for the Drift Detection API.

A request carries a batch of feature observations (the recent production window);
the API scores each monitored feature's distribution against the baked reference
profile with the Population Stability Index (PSI). The batch-size bounds double as
the equivalence-partitioning / boundary-value anchors for the validation tests
(empty batch rejected, 1 observation is the lower boundary, over ``MAX_OBSERVATIONS``
rejected).
"""

from pydantic import BaseModel, Field

#: A single numeric feature value in an observation.
FeatureValue = float | int

#: Upper bound on the number of observations accepted in one request.
MAX_OBSERVATIONS = 100_000

#: Drift status labels derived from the PSI thresholds.
STATUS_STABLE = "stable"
STATUS_MODERATE = "moderate_drift"
STATUS_SIGNIFICANT = "significant_drift"
STATUS_NO_DATA = "no_data"


class DriftRequest(BaseModel):
    """Request body for POST /drift.

    ``observations`` is the current window of feature vectors (e.g. the last hour of
    scored customers). Each item maps a feature name to its value; features absent
    from the reference profile are ignored.
    """

    observations: list[dict[str, FeatureValue]] = Field(
        ...,
        min_length=1,
        max_length=MAX_OBSERVATIONS,
        description="Current-window feature vectors to score for drift.",
        examples=[[{"total_orders_90d": 4, "total_amount_90d": 132.5}]],
    )


class FeatureDrift(BaseModel):
    """Per-feature drift result."""

    feature: str = Field(..., description="Monitored feature name.")
    psi: float = Field(..., description="Population Stability Index vs the reference.")
    status: str = Field(
        ..., description="stable | moderate_drift | significant_drift | no_data."
    )
    drifted: bool = Field(
        ..., description="True when PSI crosses the significant-drift threshold."
    )
    n_samples: int = Field(
        ..., description="Non-null observations used for this feature's PSI."
    )


class DriftResponse(BaseModel):
    """Aggregate drift report (POST /drift)."""

    n_observations: int = Field(..., description="Observations received in the batch.")
    drifted: bool = Field(
        ..., description="True if ANY monitored feature shows significant drift."
    )
    status: str = Field(..., description="Worst per-feature status across the batch.")
    features: list[FeatureDrift] = Field(..., description="Per-feature drift results.")


class ReferenceInfo(BaseModel):
    """Reference-profile summary (GET /reference)."""

    source: str
    n_reference: int
    features: dict[str, int] = Field(
        ..., description="Feature name -> number of reference bins."
    )


class HealthResponse(BaseModel):
    """Liveness/readiness payload."""

    status: str
    detail: str | None = None
