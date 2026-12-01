"""Locust load test for the Feature Retrieval API (SLA).

Exercises the real serving path — online feature retrieval (Feast/Redis) and the
inference call (KServe) — using a pool of real customer ids sampled from the gold
feature table (``customer_ids.txt``). Run headless to emit an HTML SLA report
(throughput req/s + latency percentiles):

    kubectl port-forward -n ml-serving svc/feature-retrieval-api 8080:80 &
    uv run locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8080 --html loadtest/feature_api_load_report.html

Weights approximate a read-heavy workload: feature lookups dominate, predictions next,
health checks occasionally.
"""

import random
from pathlib import Path

from locust import FastHttpUser, between, task

_IDS_FILE = Path(__file__).parent / "customer_ids.txt"
CUSTOMER_IDS = [line.strip() for line in _IDS_FILE.read_text().splitlines() if line.strip()]


class FeatureAPIUser(FastHttpUser):
    """A simulated client hitting the Feature Retrieval API."""

    # Small think-time so a modest user count still drives a high, steady request rate.
    wait_time = between(0.1, 0.5)

    def _customer(self) -> str:
        """Pick a random real customer id from the sampled pool."""
        return random.choice(CUSTOMER_IDS)

    @task(3)
    def get_features(self) -> None:
        """Online feature lookup (Feast/Redis) — the dominant read path."""
        cid = self._customer()
        self.client.get(f"/features/{cid}", name="/features/{id}")

    @task(2)
    def predict(self) -> None:
        """Feature retrieval + inference (KServe) — the scoring path."""
        cid = self._customer()
        self.client.post("/predict", json={"customer_id": cid}, name="/predict")

    @task(1)
    def healthz(self) -> None:
        """Liveness probe path (cheap)."""
        self.client.get("/healthz", name="/healthz")
