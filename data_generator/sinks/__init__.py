"""Output sinks for the data generator.

Sinks are selected at runtime by configuration (Strategy pattern) and built by
:func:`data_generator.sinks.factory.build_sink` (Factory pattern), so the
generators never hard-code a destination:

- ``local`` — Parquet (offline) / JSONL (streaming) on the local filesystem.
- ``minio`` — Parquet objects in a MinIO/S3 bucket (external Bronze source).
- ``kafka`` — JSON events to a Kafka topic (real-time stream).
"""

from data_generator.sinks.base import Sink, WriteResult
from data_generator.sinks.factory import build_sink

__all__ = ["Sink", "WriteResult", "build_sink"]
