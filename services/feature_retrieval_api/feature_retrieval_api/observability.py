"""Observability wiring for the Feature Retrieval API.

Two concerns, both safe-by-default so tests and local runs are unaffected:

* **Metrics** — a Prometheus ``/metrics`` endpoint (request count, latency, and
  in-progress gauges) via ``prometheus-fastapi-instrumentator``. Always enabled;
  Prometheus scrapes it in-cluster through a ServiceMonitor.
* **Tracing** — OpenTelemetry auto-instrumentation exporting spans over OTLP to
  Jaeger. Enabled only when ``OTEL_EXPORTER_OTLP_ENDPOINT`` is set (in-cluster), so
  no collector is required for tests or local development.
"""

import logging
import os

from fastapi import FastAPI
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from prometheus_fastapi_instrumentator import Instrumentator

logger = logging.getLogger(__name__)

#: Logical service name reported to Prometheus/Jaeger.
SERVICE_NAME = "feature-retrieval-api"


def instrument_metrics(app: FastAPI) -> None:
    """Expose Prometheus metrics at ``/metrics`` (req/s, count, failures, latency).

    Status codes are kept ungrouped so failures (5xx/4xx) are visible per handler.
    Probe and scrape endpoints are excluded to keep request-rate panels meaningful.

    The ``/metrics`` route is hand-rolled instead of ``Instrumentator.expose()`` on
    purpose: Feast (imported lazily on the first feature lookup) sets
    ``PROMETHEUS_MULTIPROC_DIR`` in the environment, which makes ``expose()`` switch to
    multiprocess mode and serve an empty registry that omits our in-process HTTP
    counters. Serving the default single-process ``REGISTRY`` directly avoids that.
    """
    Instrumentator(
        should_group_status_codes=False,
        excluded_handlers=["/metrics", "/healthz", "/readyz"],
    ).instrument(app)

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)


def instrument_tracing(app: FastAPI) -> None:  # pragma: no cover - needs a live OTLP collector
    """Export OpenTelemetry traces to Jaeger over OTLP when configured.

    No-op unless ``OTEL_EXPORTER_OTLP_ENDPOINT`` is set, so the service runs
    identically without a tracing backend (tests, local dev).
    """
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint:
        return

    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    resource = Resource.create({"service.name": SERVICE_NAME})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, insecure=True))
    )
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app)
    logger.info("OpenTelemetry tracing enabled -> %s", endpoint)
