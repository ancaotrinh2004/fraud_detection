"""Local filesystem sink: partitioned Parquet (offline) and JSONL (streaming)."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from data_generator.sinks.base import Sink, WriteResult


def _json_default(value: Any) -> str:
    """Serialize datetimes/dates to ISO-8601 for JSONL output."""
    if isinstance(value, datetime | date):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


class LocalSink(Sink):
    """Write generated data to the local filesystem.

    Offline records are written as one Parquet file per partition under
    ``<base_path>/<partition_key>=<value>/part-0.parquet`` (Hive-style layout so
    Spark can read it directly). Streaming events are appended to a single JSONL
    file under ``<base_path>``.
    """

    def __init__(self, base_path: str) -> None:
        """Initialise the sink.

        Args:
            base_path: Root directory for the output (created if missing).
        """
        self._base_path = Path(base_path)

    def write_offline(self, records: list[dict[str, Any]], *, partition_key: str) -> WriteResult:
        """Write records as Hive-partitioned Parquet.

        Args:
            records: Flat record mappings including ``partition_key``.
            partition_key: Column to partition by.

        Returns:
            A :class:`WriteResult` with per-partition counts.
        """
        self._base_path.mkdir(parents=True, exist_ok=True)
        buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for record in records:
            buckets[str(record[partition_key])].append(record)

        partitions: dict[str, int] = {}
        for value, rows in buckets.items():
            partition_dir = self._base_path / f"{partition_key}={value}"
            partition_dir.mkdir(parents=True, exist_ok=True)
            # Drop the partition column from the file body; the Hive-style
            # directory name carries it (avoids a duplicate/typed column on read).
            frame = pd.DataFrame(rows).drop(columns=[partition_key])
            # Coerce timestamps to microseconds: Spark's Parquet reader rejects
            # pyarrow's default nanosecond timestamps (TIMESTAMP(NANOS)).
            frame.to_parquet(
                partition_dir / "part-0.parquet",
                index=False,
                coerce_timestamps="us",
                allow_truncated_timestamps=True,
            )
            partitions[value] = len(rows)

        return WriteResult(
            destination=str(self._base_path),
            record_count=len(records),
            partitions=dict(sorted(partitions.items())),
        )

    def write_stream(self, records: list[dict[str, Any]]) -> WriteResult:
        """Append events to a JSONL file in emission order.

        Args:
            records: Ordered event mappings.

        Returns:
            A :class:`WriteResult` for the JSONL file.
        """
        self._base_path.mkdir(parents=True, exist_ok=True)
        target = self._base_path / "events.jsonl"
        with target.open("w", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record, default=_json_default))
                handle.write("\n")
        return WriteResult(destination=str(target), record_count=len(records))
