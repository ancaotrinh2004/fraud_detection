"""Retrain-trigger step (final step of the drift pipeline).

Calls the **Kubeflow Pipelines** API to start a new run of the training pipeline, so a
detected drift can kick off a retrain. Uses the KFP v1beta1 REST API directly (no heavy
SDK): find the latest training pipeline, ensure a dedicated experiment exists, then create
a run of that pipeline's default version.

Configuration via environment variables:
    KFP_HOST                 base URL (default the in-cluster ml-pipeline API service)
    TRAINING_PIPELINE_PREFIX pipeline name prefix to match (default "Training")
    RETRAIN_EXPERIMENT       experiment name to own the run (default "drift-retrain")
"""

from __future__ import annotations

import logging
import os
import time

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("trigger_retrain")

TIMEOUT = 30


def _latest_training_pipeline(host: str, prefix: str) -> dict:
    """Return the most recently created pipeline whose name starts with ``prefix``."""
    resp = requests.get(f"{host}/apis/v1beta1/pipelines",
                        params={"page_size": 100}, timeout=TIMEOUT)
    resp.raise_for_status()
    pipelines = resp.json().get("pipelines", [])
    matches = [p for p in pipelines if p.get("name", "").startswith(prefix)]
    if not matches:
        raise RuntimeError(f"No pipeline with name prefix {prefix!r} found in KFP")
    matches.sort(key=lambda p: p.get("created_at", ""), reverse=True)
    chosen = matches[0]
    logger.info("Selected training pipeline: %s (id=%s)", chosen["name"], chosen["id"])
    return chosen


def _default_version_id(pipeline: dict) -> str:
    """Extract the pipeline's default version id (the runnable artifact)."""
    version = pipeline.get("default_version") or {}
    version_id = version.get("id") or pipeline["id"]
    return version_id


def _ensure_experiment(host: str, name: str) -> str:
    """Return the id of experiment ``name``, creating it if it does not exist."""
    resp = requests.get(
        f"{host}/apis/v1beta1/experiments",
        params={"filter": '{"predicates":[{"key":"name","op":"EQUALS","string_value":"%s"}]}' % name},
        timeout=TIMEOUT,
    )
    resp.raise_for_status()
    experiments = resp.json().get("experiments") or []
    if experiments:
        return experiments[0]["id"]
    created = requests.post(f"{host}/apis/v1beta1/experiments",
                            json={"name": name}, timeout=TIMEOUT)
    created.raise_for_status()
    exp_id = created.json()["id"]
    logger.info("Created experiment %s (id=%s)", name, exp_id)
    return exp_id


def main() -> None:
    """Trigger a training-pipeline run via the Kubeflow Pipelines API."""
    host = os.getenv("KFP_HOST", "http://ml-pipeline.kubeflow.svc.cluster.local:8888")
    prefix = os.getenv("TRAINING_PIPELINE_PREFIX", "Training")
    experiment = os.getenv("RETRAIN_EXPERIMENT", "drift-retrain")

    pipeline = _latest_training_pipeline(host, prefix)
    version_id = _default_version_id(pipeline)
    exp_id = _ensure_experiment(host, experiment)

    run_name = f"drift-retrain-{time.strftime('%Y%m%d-%H%M%S')}"
    body = {
        "name": run_name,
        "description": "Retrain triggered by the data_drift_monitor pipeline (§13)",
        "resource_references": [
            {"key": {"type": "EXPERIMENT", "id": exp_id}, "relationship": "OWNER"},
            {"key": {"type": "PIPELINE_VERSION", "id": version_id}, "relationship": "CREATOR"},
        ],
    }
    resp = requests.post(f"{host}/apis/v1beta1/runs", json=body, timeout=TIMEOUT)
    resp.raise_for_status()
    run_id = resp.json().get("run", {}).get("id", "?")
    logger.info("Triggered retrain run %s (id=%s) of pipeline %s", run_name, run_id, pipeline["name"])


if __name__ == "__main__":
    main()
