"""Flink streaming processing jobs.

Streaming jobs that consume the transaction event stream and compute real-time
features with windowing, handling bursts, late arrivals and duplicates. These
features later merge into the Feast feature store. See ``docs/flink_streaming.md``.
"""
