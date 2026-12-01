# Multi-stage image for the Feature Retrieval API.
#
# requirements.txt is exported from uv:
#   uv export --no-dev --no-emit-project --no-hashes --format requirements-txt > requirements.txt
#
# Image size (measured 2026-07-08):
#   builder ~1.5 GB (pip cache + all wheels incl. feast/pyarrow/pandas)
#   runtime ~700 MB (venv only; ~half the builder — no pip cache / build toolchain).
#   The venv is dominated by pyarrow + pandas + numpy pulled in by feast.
FROM python:3.11-slim AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .
# BuildKit cache mount: reuse the pip download cache across rebuilds (slow PyPI link).
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

# ---------------------------------------------------------------------------
FROM python:3.11-slim AS runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    FRA_FEAST_REPO_PATH=feature_repo

# Non-root runtime user.
RUN useradd --create-home --uid 10001 appuser
WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY feature_retrieval_api/ ./feature_retrieval_api/
COPY feature_repo/ ./feature_repo/

USER appuser
EXPOSE 8000

# One uvicorn worker per pod; scale horizontally via the Deployment/KEDA, not workers.
CMD ["uvicorn", "feature_retrieval_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
