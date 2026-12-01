# Multi-stage image for the KServe custom fraud predictor.
#
# requirements.txt is exported from uv:
#   uv export --no-dev --no-emit-project --no-hashes --format requirements-txt > requirements.txt
#
# Image size (measured 2026-07-09):
#   The venv is dominated by the kserve model server (pulls ray), mlflow, xgboost,
#   scikit-learn and pandas — this is a full model-server image, larger than the thin
#   FastAPI services. Multi-stage keeps the pip cache + build toolchain out of runtime.
FROM python:3.11-slim AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

# ---------------------------------------------------------------------------
FROM python:3.11-slim AS runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN useradd --create-home --uid 10001 appuser
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY inference_predictor/ ./inference_predictor/

USER appuser
# KServe v1 REST on 8080. --model_name / --http_port / --workers are supplied by the
# InferenceService `args:` (see deploy/inference_predictor). Model-selection config comes
# from INF_* env vars.
EXPOSE 8080
ENTRYPOINT ["python", "-m", "inference_predictor"]
