"""Flink streaming job: windowed per-customer transaction features.

Wires the pipeline:

    Kafka(transactions_stream)
      -> [dedup on event_id]            (variants: dedup, full)
      -> assign event-time watermarks   (bounded-out-of-orderness for late/full)
      -> key_by(customer_id)
      -> [rebalance + buffer batching]  (variants: burst, full)
      -> tumbling event-time window     (the windowing code)
      -> aggregate count/sum/avg + late-count
      -> Kafka(transaction_features)

A single ``FLINK_JOB_VARIANT`` chooses which optimization is active so the same
code path produces distinctly named Flink jobs for the UI screenshots
(``fraud-features-baseline`` ... ``fraud-features-full``). See
``processing/flink_jobs/settings.py`` and ``docs/flink_streaming.md``.

This module builds and submits a Flink job, so it runs only against a Flink
runtime and is excluded from unit-test coverage; the pure logic it drives lives
in ``events.py`` and is tested directly. PyFlink is imported lazily so the
module imports cleanly (for linting/tests) without the engine installed.
"""

from __future__ import annotations

from .settings import StreamSettings


def _build_kafka_source(settings: StreamSettings):  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Build the ``KafkaSource`` reading raw transaction JSON from earliest.

    Earliest (not latest) offsets let the job also process events already sitting
    in the topic — friendlier for the local demo where the generator may finish
    before the job starts.
    """
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetsInitializer,
        KafkaSource,
    )

    return (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.bootstrap_servers)
        .set_topics(settings.source_topic)
        .set_group_id(settings.group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def _build_kafka_sink(settings: StreamSettings):  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Build the ``KafkaSink`` writing feature JSON to the features topic."""
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream.connectors.kafka import (
        DeliveryGuarantee,
        KafkaRecordSerializationSchema,
        KafkaSink,
    )

    record_serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(settings.sink_topic)
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(settings.bootstrap_servers)
        .set_record_serializer(record_serializer)
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def _watermark_strategy(settings: StreamSettings):  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Build the event-time watermark strategy for the active variant.

    The baseline uses monotonous timestamps (zero tolerance) so late events fall
    beyond the watermark and are dropped — the very problem the ``late`` variant
    fixes with bounded-out-of-orderness watermarks.
    """
    from pyflink.common import Duration
    from pyflink.common.watermark_strategy import (
        TimestampAssigner,
        WatermarkStrategy,
    )

    from .events import parse_event

    class _EventTimestampAssigner(TimestampAssigner):
        """Extract event time (epoch ms) from the raw transaction JSON."""

        def extract_timestamp(self, value, record_timestamp):  # type: ignore[no-untyped-def]
            try:
                return parse_event(value).event_time_ms
            except ValueError:
                return record_timestamp

    if settings.late_handling_enabled and settings.out_of_orderness_seconds > 0:
        base = WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(settings.out_of_orderness_seconds)
        )
    else:
        base = WatermarkStrategy.for_monotonous_timestamps()
    return base.with_timestamp_assigner(_EventTimestampAssigner())


def _build_dedup_function(settings: StreamSettings):  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Build the keyed de-duplication function (keyed by ``event_id``).

    Keeps a single TTL'd boolean in ``ValueState`` per ``event_id``: the first
    occurrence is forwarded and the flag set; any later occurrence within the TTL
    is dropped. The TTL bounds state growth for the unbounded id space.
    """
    from pyflink.common import Time, Types
    from pyflink.datastream import KeyedProcessFunction, RuntimeContext
    from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

    ttl_seconds = settings.dedup_ttl_seconds

    class _DedupFunction(KeyedProcessFunction):
        """Drop repeated ``event_id`` values seen within the TTL window."""

        def __init__(self) -> None:
            self._seen = None

        def open(self, runtime_context: RuntimeContext) -> None:
            descriptor = ValueStateDescriptor("seen_event", Types.BOOLEAN())
            ttl_config = (
                StateTtlConfig.new_builder(Time.seconds(ttl_seconds))
                .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .set_state_visibility(
                    StateTtlConfig.StateVisibility.NeverReturnExpired
                )
                .build()
            )
            descriptor.enable_time_to_live(ttl_config)
            self._seen = runtime_context.get_state(descriptor)

        def process_element(self, value, ctx):  # type: ignore[no-untyped-def]
            if self._seen.value():
                return  # duplicate within TTL -> drop
            self._seen.update(True)
            yield value

    return _DedupFunction()


def _build_feature_window_function():  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Build the ``ProcessWindowFunction`` that aggregates a window per key."""
    from pyflink.datastream import ProcessWindowFunction

    from .events import aggregate_window, feature_to_json, parse_event

    class _FeatureWindowFunction(ProcessWindowFunction):
        """Reduce a customer's windowed events into a feature JSON record."""

        def process(self, key, context, elements):  # type: ignore[no-untyped-def]
            parsed = []
            for raw in elements:
                try:
                    parsed.append(parse_event(raw))
                except ValueError:
                    continue
            window = context.window()
            feature = aggregate_window(key, window.start, window.end, parsed)
            yield feature_to_json(feature)

    return _FeatureWindowFunction()


def _customer_key(raw: str) -> str:  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Extract the ``customer_id`` key from a raw transaction JSON message.

    Falling back to the raw string keeps a malformed message in a single
    partition (the window function then drops it) rather than failing the key
    selector.
    """
    import json

    try:
        return str(json.loads(raw)["customer_id"])
    except (ValueError, KeyError, TypeError):
        return raw


def build_pipeline(env, settings: StreamSettings):  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Attach the source -> window -> sink pipeline to a Flink environment.

    Args:
        env: A ``StreamExecutionEnvironment``.
        settings: The resolved stream settings (selects the variant).

    Returns:
        The environment, with the pipeline attached (for chaining/execution).
    """
    from pyflink.common import Time, Types
    from pyflink.datastream.window import TumblingEventTimeWindows

    # PyFlink bundles the engine but not the Kafka connector JAR; the job image
    # ships it on /opt/flink/lib. Register it explicitly only if a path is given.
    if settings.kafka_connector_jar:
        from pathlib import Path

        env.add_jars(Path(settings.kafka_connector_jar).resolve().as_uri())

    env.set_parallelism(settings.parallelism)
    env.enable_checkpointing(settings.checkpoint_interval_ms)
    # Burst handling: batch more records per network buffer before flushing so a
    # traffic spike does not thrash the network stack (trades a little latency
    # for throughput). The baseline leaves the default (flush-per-record).
    if settings.burst_handling_enabled and settings.buffer_timeout_ms > 0:
        env.set_buffer_timeout(settings.buffer_timeout_ms)

    source = _build_kafka_source(settings)
    stream = env.from_source(
        source, _watermark_strategy(settings), "transactions-kafka"
    )

    # De-duplication (dedup/full): drop repeated event_ids before aggregation.
    if settings.dedup_enabled:
        stream = (
            stream.key_by(_customer_key_by_event_id, key_type=Types.STRING())
            .process(_build_dedup_function(settings), output_type=Types.STRING())
        )

    keyed = stream.key_by(_customer_key, key_type=Types.STRING())

    # Burst handling: rebalance across the raised parallelism so a hot broker
    # partition does not pin all load on one subtask. Applied after keying would
    # break key locality, so we rely on the raised parallelism + buffer batching;
    # key_by already redistributes by hash.
    windowed = keyed.window(TumblingEventTimeWindows.of(Time.seconds(settings.window_seconds)))

    # Late handling: keep the window open for extra lateness so events arriving
    # after the watermark still update their (already-fired) window.
    if settings.late_handling_enabled and settings.allowed_lateness_seconds > 0:
        windowed = windowed.allowed_lateness(settings.allowed_lateness_seconds * 1000)

    features = windowed.process(
        _build_feature_window_function(), output_type=Types.STRING()
    )
    features.sink_to(_build_kafka_sink(settings))
    return env


def _customer_key_by_event_id(raw: str) -> str:  # type: ignore[no-untyped-def]  # pragma: no cover - requires Flink runtime
    """Key selector for de-duplication: the event's ``event_id``."""
    import json

    try:
        return str(json.loads(raw)["event_id"])
    except (ValueError, KeyError, TypeError):
        return raw


def main() -> None:  # pragma: no cover - requires Flink runtime
    """CLI entrypoint: build the pipeline from env settings and execute it."""
    from pyflink.datastream import StreamExecutionEnvironment

    settings = StreamSettings.from_env()
    env = StreamExecutionEnvironment.get_execution_environment()
    build_pipeline(env, settings)
    env.execute(f"fraud-features-{settings.variant}")


if __name__ == "__main__":  # pragma: no cover
    main()
