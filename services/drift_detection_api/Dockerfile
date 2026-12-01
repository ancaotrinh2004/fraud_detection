# Multi-stage image for the Drift Detection API.
#
# requirements.txt is exported from uv:
#   uv export --no-dev --no-emit-project --no-hashes --format requirements-txt > requirements.txt
#
# Image size (measured 2026-07-08):
#   builder ~380 MB (pip cache + wheels: fastapi/uvicorn/numpy/pydantic)
#   runtime ~230 MB (venv only; no pip cache / build toolchain).
#   Much smaller than the Feature Retrieval API (~700 MB) — no feast/pyarrow/pandas;
#   the drift baseline is a baked JSON profile scored with NumPy only.
FROM python:3.11-slim AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .
# BuildKit cache mount: reuse the pip download cache across rebuilds.
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

# ---------------------------------------------------------------------------
FROM python:3.11-slim AS runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DDA_REFERENCE_PATH=reference_profile.json

# Non-root runtime user.
RUN useradd --create-home --uid 10001 appuser
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY drift_detection_api/ ./drift_detection_api/
COPY reference_profile.json ./reference_profile.json

USER appuser
EXPOSE 8000

# One uvicorn worker per pod; scale horizontally via the Deployment/KEDA, not workers.
CMD ["uvicorn", "drift_detection_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
