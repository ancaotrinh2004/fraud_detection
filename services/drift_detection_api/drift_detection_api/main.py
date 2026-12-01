"""FastAPI application for the Drift Detection Web API.

Routes:
    GET  /healthz     liveness (never touches the reference profile)
    GET  /readyz      readiness (reference profile loaded with monitored features)
    GET  /reference   reference-profile summary
    POST /drift       PSI drift score for a batch of current observations

The detector lives on ``app.state`` and is resolved through a FastAPI dependency, so
tests inject a fake/prebuilt detector without loading the baked JSON profile.
"""

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Request, status

from . import __version__
from .config import Settings, get_settings
from .drift import DriftDetector
from .models import DriftRequest, DriftResponse, HealthResponse, ReferenceInfo
from .observability import instrument_metrics, instrument_tracing
from .reference import ReferenceProfile


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Load the reference profile and build the detector once at startup."""
    settings: Settings = app.state.settings
    profile = ReferenceProfile.load(settings.reference_path)
    app.state.detector = DriftDetector(
        profile=profile,
        features=settings.features,
        psi_warn=settings.psi_warn,
        psi_alert=settings.psi_alert,
        epsilon=settings.psi_epsilon,
    )
    app.state.profile = profile
    yield


def create_app(settings: Settings | None = None) -> FastAPI:
    """Application factory (keeps tests isolated from process-wide settings)."""
    settings = settings or get_settings()
    app = FastAPI(
        title="Drift Detection API",
        version=__version__,
        summary="Score feature distributions for drift against a reference (PSI).",
        lifespan=lifespan,
    )
    app.state.settings = settings
    instrument_metrics(app)
    instrument_tracing(app)
    return app


def get_detector(request: Request) -> DriftDetector:
    """Resolve the DriftDetector from app state."""
    return request.app.state.detector


app = create_app()


@app.get("/healthz", response_model=HealthResponse, tags=["health"])
async def healthz() -> HealthResponse:
    """Liveness probe — always OK if the process is up."""
    return HealthResponse(status="ok")


@app.get("/readyz", response_model=HealthResponse, tags=["health"])
async def readyz(detector: DriftDetector = Depends(get_detector)) -> HealthResponse:
    """Readiness probe — verifies the reference profile is loaded and usable."""
    try:
        detector.ready()
    except Exception as exc:  # noqa: BLE001 - surface any load failure as 503
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"reference profile not ready: {exc}",
        ) from exc
    return HealthResponse(status="ok", detail="reference profile loaded")


@app.get("/reference", response_model=ReferenceInfo, tags=["drift"])
async def reference(request: Request) -> ReferenceInfo:
    """Return a summary of the baked reference profile."""
    profile: ReferenceProfile = request.app.state.profile
    return ReferenceInfo(
        source=profile.source,
        n_reference=profile.n_reference,
        features=profile.summary(),
    )


@app.post("/drift", response_model=DriftResponse, tags=["drift"])
async def drift(
    body: DriftRequest,
    detector: DriftDetector = Depends(get_detector),
) -> DriftResponse:
    """Score a batch of current observations for distribution drift (PSI)."""
    try:
        results, any_drift, worst = await detector.detect(body.observations)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"drift scoring failed: {exc}",
        ) from exc
    return DriftResponse(
        n_observations=len(body.observations),
        drifted=any_drift,
        status=worst,
        features=results,
    )
