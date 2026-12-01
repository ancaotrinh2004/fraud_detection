"""Factory that builds a :class:`Sink` from a :class:`SinkConfig`."""

from __future__ import annotations

from data_generator.config import SinkConfig
from data_generator.sinks.base import Sink


def build_sink(config: SinkConfig) -> Sink:
    """Instantiate the sink selected by configuration (Factory pattern).

    Concrete sink modules are imported lazily so optional dependencies
    (``boto3`` for MinIO, ``kafka-python`` for Kafka) are only required when
    that sink is actually used.

    Args:
        config: The sink configuration (``kind`` plus ``options``).

    Returns:
        A ready-to-use :class:`Sink` instance.

    Raises:
        ValueError: If ``config.kind`` is not a known sink type.
    """
    kind = config.kind.lower()
    options = config.options

    if kind == "local":
        from data_generator.sinks.local import LocalSink

        return LocalSink(base_path=options["base_path"])

    if kind == "minio":
        from data_generator.sinks.minio import MinioSink

        return MinioSink(
            bucket=options["bucket"],
            prefix=options.get("prefix", ""),
            endpoint_url_env=options.get("endpoint_url_env", "MINIO_ENDPOINT_URL"),
            access_key_env=options.get("access_key_env", "MINIO_ACCESS_KEY"),
            secret_key_env=options.get("secret_key_env", "MINIO_SECRET_KEY"),
            region=options.get("region", "us-east-1"),
        )

    if kind == "kafka":
        from data_generator.sinks.kafka import KafkaSink

        return KafkaSink(
            topic=options["topic"],
            bootstrap_servers_env=options.get("bootstrap_servers_env", "KAFKA_BOOTSTRAP_SERVERS"),
            key_field=options.get("key_field", "customer_id"),
        )

    raise ValueError(f"unknown sink kind: {config.kind!r} (expected local|minio|kafka)")
