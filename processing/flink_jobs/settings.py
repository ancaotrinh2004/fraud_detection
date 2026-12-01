"""Configuration for the Flink streaming feature job.

Everything is read from the environment so nothing is hardcoded: Kafka
connection from ``KAFKA_*`` variables, the windowing / watermark / dedup knobs
from ``FLINK_*`` variables, and the optimization ``variant`` from
``FLINK_JOB_VARIANT``. Sensible non-secret defaults are provided for local
development.

The ``variant`` selects which optimization the job demonstrates so a
single code path produces distinctly named Flink jobs for the UI screenshots:

* ``baseline`` — event-time tumbling window, no tolerance, no dedup (shows the
  raw problems: duplicates double-count and late events are dropped).
* ``burst``    — higher parallelism + ``rebalance`` + buffer-timeout batching to
  absorb the generator's traffic bursts without runaway backpressure.
* ``late``     — bounded-out-of-orderness watermarks + ``allowedLateness`` so
  late-arriving events still land in their window.
* ``dedup``    — keyed de-duplication on ``event_id`` (TTL'd state) to drop the
  duplicates the generator injects.
* ``full``     — all of the above together.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

# Optimization variants; see the module docstring.
VARIANTS: tuple[str, ...] = ("baseline", "burst", "late", "dedup", "full")


@dataclass(frozen=True)
class StreamSettings:
    """Resolved Kafka / windowing / optimization settings for the Flink job.

    Attributes:
        bootstrap_servers: Comma-separated Kafka ``host:port`` broker list.
        source_topic: Topic carrying raw transaction events from the generator.
        sink_topic: Topic the windowed per-customer features are written to.
        group_id: Kafka consumer group id for the Flink source.
        variant: Which optimization variant to run (see ``VARIANTS``).
        window_seconds: Tumbling event-time window length, in seconds.
        out_of_orderness_seconds: Watermark bounded-out-of-orderness tolerance
            (0 for the baseline, > 0 for ``late``/``full``).
        allowed_lateness_seconds: Extra window lateness allowance beyond the
            watermark, in seconds (``late``/``full`` only).
        dedup_ttl_seconds: How long the dedup state remembers an ``event_id``.
        parallelism: Job parallelism (raised for the burst-handling variant).
        buffer_timeout_ms: Network buffer flush timeout; higher values batch more
            records per buffer under bursts (``-1`` = flush only when full).
        checkpoint_interval_ms: Flink checkpoint interval, in milliseconds.
        kafka_connector_jar: Optional path to the Flink Kafka connector JAR. The
            job image ships it on ``/opt/flink/lib`` so this is normally unset.
    """

    bootstrap_servers: str
    source_topic: str
    sink_topic: str
    group_id: str
    variant: str
    window_seconds: int
    out_of_orderness_seconds: int
    allowed_lateness_seconds: int
    dedup_ttl_seconds: int
    parallelism: int
    buffer_timeout_ms: int
    checkpoint_interval_ms: int
    kafka_connector_jar: str | None = None

    @property
    def dedup_enabled(self) -> bool:
        """Whether keyed de-duplication should run for this variant."""
        return self.variant in {"dedup", "full"}

    @property
    def burst_handling_enabled(self) -> bool:
        """Whether burst handling (rebalance + buffer batching) should run."""
        return self.variant in {"burst", "full"}

    @property
    def late_handling_enabled(self) -> bool:
        """Whether late-arrival handling (watermark tolerance + lateness) runs."""
        return self.variant in {"late", "full"}

    @classmethod
    def from_env(cls) -> StreamSettings:
        """Build settings from environment variables with local-dev defaults.

        Returns:
            A populated :class:`StreamSettings`. Unknown ``FLINK_JOB_VARIANT``
            values fall back to ``baseline``.

        Raises:
            ValueError: never; invalid variants are coerced to ``baseline``.
        """
        variant = os.environ.get("FLINK_JOB_VARIANT", "baseline").strip().lower()
        if variant not in VARIANTS:
            variant = "baseline"

        # Variant-driven defaults; still individually overridable by env.
        default_ooo = 120 if variant in {"late", "full"} else 0
        default_lateness = 300 if variant in {"late", "full"} else 0
        default_parallelism = 3 if variant in {"burst", "full"} else 1
        default_buffer_ms = 100 if variant in {"burst", "full"} else 0

        return cls(
            bootstrap_servers=os.environ.get(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            source_topic=os.environ.get("KAFKA_SOURCE_TOPIC", "transactions_stream"),
            sink_topic=os.environ.get("KAFKA_FEATURES_TOPIC", "transaction_features"),
            group_id=os.environ.get("KAFKA_GROUP_ID", "fraud-flink-features"),
            variant=variant,
            window_seconds=int(os.environ.get("FLINK_WINDOW_SECONDS", "60")),
            out_of_orderness_seconds=int(
                os.environ.get("FLINK_OUT_OF_ORDERNESS_SECONDS", str(default_ooo))
            ),
            allowed_lateness_seconds=int(
                os.environ.get("FLINK_ALLOWED_LATENESS_SECONDS", str(default_lateness))
            ),
            dedup_ttl_seconds=int(os.environ.get("FLINK_DEDUP_TTL_SECONDS", "900")),
            parallelism=int(
                os.environ.get("FLINK_PARALLELISM", str(default_parallelism))
            ),
            buffer_timeout_ms=int(
                os.environ.get("FLINK_BUFFER_TIMEOUT_MS", str(default_buffer_ms))
            ),
            checkpoint_interval_ms=int(
                os.environ.get("FLINK_CHECKPOINT_INTERVAL_MS", "30000")
            ),
            kafka_connector_jar=os.environ.get("FLINK_KAFKA_CONNECTOR_JAR"),
        )
