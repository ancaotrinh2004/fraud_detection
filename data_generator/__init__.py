"""Data generator package.

Generates offline (batch) and streaming transaction data for the fraud
detection platform, deliberately injecting data-quality problems (skew, high
cardinality, schema evolution, duplicates, bursts, late arrivals, drift) so the
downstream Spark/Flink jobs can demonstrate how they are handled.

See ``docs/data_generator.md`` for the design and configuration.
"""
