# Feast runtime image for the fraud detection platform.
#
# Runs three in-cluster jobs against the platform Postgres/Redis/Kafka:
#   * feast materialize-incremental      (Airflow DAG materialize_offline_to_online)
#   * python stream_ingest.py --target online   (push Flink features -> Redis)
#   * python stream_ingest.py --target offline  (push Flink features -> Postgres)
#
# requirements.txt is exported from the feature_store uv project
# (`uv export --no-dev --no-hashes --no-emit-project`). Build from the REPO ROOT:
#   docker build -f feature_store/Dockerfile -t fraud/feast:0.1.0 .
# Multi-stage keeps the runtime image lean (build toolchain stays in the builder).

# --- Stage 1: install dependencies into an isolated venv ---------------------
FROM python:3.12-slim AS builder
WORKDIR /build
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc \
    && rm -rf /var/lib/apt/lists/*
COPY feature_store/requirements.txt .
RUN python -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venv/bin/pip install --no-cache-dir -r requirements.txt

# --- Stage 2: slim runtime ---------------------------------------------------
FROM python:3.12-slim
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH" \
    FEAST_REPO_PATH=feature_repo \
    PYTHONUNBUFFERED=1
COPY feature_store/feature_repo/ /app/feature_repo/
COPY feature_store/stream_ingest.py /app/stream_ingest.py
# Default command; overridden per job in the k8s manifests / Airflow DAG.
CMD ["python", "stream_ingest.py", "--target", "online"]
