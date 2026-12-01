# Multi-stage image for the data-drift monitor + retrain trigger.
# Runs as two KubernetesPodOperator tasks in the `data_drift_monitor` Airflow DAG:
#   python drift_monitor.py     -> PSI vs reference, push to Pushgateway
#   python trigger_retrain.py   -> call the Kubeflow Pipelines API to start a retrain
#
# requirements.txt is exported from uv (see pyproject.toml); pip is used inside the image.

# ---- builder: install deps into a venv ----
FROM python:3.11-slim AS builder
WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
COPY requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

# ---- runtime ----
FROM python:3.11-slim
ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY drift_monitor.py trigger_retrain.py reference_profile.json ./
# Default task; the DAG overrides the command per task.
CMD ["python", "drift_monitor.py"]
