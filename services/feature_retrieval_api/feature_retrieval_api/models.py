"""Pydantic request/response schemas for the Feature Retrieval API.

``customer_id`` is a string natural key (e.g. ``CUST_82268``) matching the Feast
STRING entity. Its length bounds double as the equivalence-partitioning /
boundary-value anchors for the validation tests (empty rejected, 1 char is the
lower boundary, over ``MAX_ID_LEN`` rejected).
"""

from pydantic import BaseModel, Field

#: A single feature value returned from the online store (numeric or missing).
FeatureValue = float | int | None

#: Upper bound on the customer id length (guards against absurd keys).
MAX_ID_LEN = 64


class PredictRequest(BaseModel):
    """Request body for POST /predict."""

    customer_id: str = Field(
        ...,
        min_length=1,
        max_length=MAX_ID_LEN,
        description="Customer natural key to score (e.g. CUST_82268).",
        examples=["CUST_82268"],
    )


class FeatureResponse(BaseModel):
    """Online features for one customer (GET /features/{customer_id})."""

    customer_id: str = Field(..., description="The requested customer id.")
    features: dict[str, FeatureValue] = Field(
        ..., description="Feature name -> value from the online store."
    )
    found: bool = Field(
        ..., description="True if the online store had a materialized row for the id."
    )


class PredictResponse(BaseModel):
    """Feature retrieval + inference result (POST /predict)."""

    customer_id: str
    features: dict[str, FeatureValue]
    found: bool = Field(..., description="Whether online features were found.")
    prediction: float | None = Field(
        None, description="Fraud probability from the inference engine, if available."
    )
    is_fraud: bool | None = Field(
        None, description="prediction >= 0.5, or null when no inference was performed."
    )
    inference_available: bool = Field(
        ..., description="Whether the inference engine was reachable and returned a score."
    )


class HealthResponse(BaseModel):
    """Liveness/readiness payload."""

    status: str
    detail: str | None = None
