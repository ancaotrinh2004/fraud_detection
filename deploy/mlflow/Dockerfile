# MLflow tracking + model-registry server.
# Multi-stage: install into an isolated virtualenv in the builder, then copy the
# venv into a slim runtime — keeps the final image free of build toolchain.
FROM python:3.11-slim AS builder

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

FROM python:3.11-slim AS runtime

# psycopg2-binary needs libpq at runtime; boto3 is pure-python.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq5 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

EXPOSE 5000

# Backend store URI + artifact/S3 settings are injected via env at runtime.
ENTRYPOINT ["mlflow"]
