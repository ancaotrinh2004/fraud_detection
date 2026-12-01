"""FastAPI application for the Feature Retrieval Web API.

Routes:
    GET  /healthz               liveness (never touches dependencies)
    GET  /readyz                readiness (Feast registry/online store reachable)
    GET  /features/{id}         online features for a customer
    POST /predict               features + fraud prediction via the inference engine

The service objects live on ``app.state`` and are resolved through FastAPI
dependencies, so tests can inject fakes without a live Redis/Postgres/KServe.
"""

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Path, Request, status

from . import __version__
from .config import Settings, get_settings
from .feast_client import FeatureService
from .inference import InferenceClient
from .models import (
    MAX_ID_LEN,
    FeatureResponse,
    HealthResponse,
    PredictRequest,
    PredictResponse,
)
from .observability import instrument_metrics, instrument_tracing


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Build the feature + inference clients once at startup.

    Construction is connection-free (Feast connects lazily on first use), so the pod
    starts and serves /healthz even if the online store is momentarily unavailable.
    """
    settings: Settings = app.state.settings
    app.state.feature_service = FeatureService(
        repo_path=settings.feast_repo_path,
        feature_refs=settings.feature_refs,
        entity_key=settings.entity_key,
    )
    app.state.inference = InferenceClient(
        url=settings.inference_url,
        feature_order=settings.features,
        timeout_s=settings.inference_timeout_s,
    )
    yield


def create_app(settings: Settings | None = None) -> FastAPI:
    """Application factory (keeps tests isolated from process-wide settings)."""
    settings = settings or get_settings()
    app = FastAPI(
        title="Feature Retrieval API",
        version=__version__,
        summary="Serve online features by customer id and forward to inference.",
        lifespan=lifespan,
    )
    app.state.settings = settings
    instrument_metrics(app)
    instrument_tracing(app)
    return app


def get_feature_service(request: Request) -> FeatureService:
    """Resolve the FeatureService from app state."""
    return request.app.state.feature_service


def get_inference_client(request: Request) -> InferenceClient:
    """Resolve the InferenceClient from app state."""
    return request.app.state.inference


app = create_app()


@app.get("/healthz", response_model=HealthResponse, tags=["health"])
async def healthz() -> HealthResponse:
    """Liveness probe — always OK if the process is up."""
    return HealthResponse(status="ok")


@app.get("/readyz", response_model=HealthResponse, tags=["health"])
async def readyz(
    service: FeatureService = Depends(get_feature_service),
) -> HealthResponse:
    """Readiness probe — verifies the Feast store/registry is reachable."""
    try:
        await service.ready()
    except Exception as exc:  # noqa: BLE001 - surface any backend failure as 503
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"feature store not ready: {exc}",
        ) from exc
    return HealthResponse(status="ok", detail="feature store reachable")


@app.get("/features/{customer_id}", response_model=FeatureResponse, tags=["features"])
async def get_features(
    customer_id: str = Path(
        ..., min_length=1, max_length=MAX_ID_LEN, description="Customer natural key."
    ),
    service: FeatureService = Depends(get_feature_service),
) -> FeatureResponse:
    """Return the online features for a single customer."""
    try:
        features, found = await service.get_features(customer_id)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"online store read failed: {exc}",
        ) from exc
    return FeatureResponse(customer_id=customer_id, features=features, found=found)


@app.post("/predict", response_model=PredictResponse, tags=["inference"])
async def predict(
    body: PredictRequest,
    service: FeatureService = Depends(get_feature_service),
    inference: InferenceClient = Depends(get_inference_client),
) -> PredictResponse:
    """Retrieve a customer's online features and forward them to the inference engine.

    Degrades gracefully: if the inference engine is not configured/reachable the
    features are still returned with ``inference_available=false``.
    """
    try:
        features, found = await service.get_features(body.customer_id)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"online store read failed: {exc}",
        ) from exc

    prediction: float | None = None
    if found and inference.enabled:
        try:
            prediction = await inference.predict(features)
        except Exception:  # noqa: BLE001 - inference is best-effort, never 500 here
            prediction = None

    return PredictResponse(
        customer_id=body.customer_id,
        features=features,
        found=found,
        prediction=prediction,
        is_fraud=(prediction >= 0.5) if prediction is not None else None,
        inference_available=prediction is not None,
    )
