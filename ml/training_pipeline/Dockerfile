# syntax=docker/dockerfile:1
# Base image for the KFP training-pipeline components.
# Multi-stage: build all wheels into an isolated venv, then copy it into a slim
# runtime so the build toolchain is discarded.
#
# Image size (measured 2026-07-08):
#   builder   ~1.7 GB (pip cache + build toolchain + all wheels; no CUDA — see xgboost pin)
#   runtime   ~1.58 GB (venv + libgomp/libpq; dominated by the xgboost 2.0.3 wheel
#             which bundles libxgboost.so, plus pyarrow/scipy/numpy and the deltalake
#             wheel which bundles a native rust engine — added for data versioning,
#             ~0.15 GB over the pre-deltalake 1.43 GB)
FROM python:3.11-slim AS builder

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# A BuildKit cache mount persists pip's download cache across rebuilds, so a build
# interrupted by this host's slow PyPI link resumes without re-downloading. Longer
# timeout + more retries tolerate the low bandwidth.
ENV PIP_DEFAULT_TIMEOUT=120 PIP_RETRIES=10
COPY requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /tmp/requirements.txt

FROM python:3.11-slim AS runtime

# libgomp1: XGBoost's OpenMP runtime (required, else `import xgboost` fails).
# libpq5: harmless safety for psycopg2 (psycopg2-binary bundles its own libpq).
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 libpq5 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# No ENTRYPOINT/CMD: KFP injects the component command at run time. This image
# only provides the Python environment the components import.
