"""Sink abstraction shared by every output destination (Strategy pattern)."""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from typing import Any


@dataclass
class WriteResult:
    """Summary of what a sink wrote, surfaced in the quality report.

    Attributes:
        destination: Human-readable target (path, bucket/prefix, or topic).
        record_count: Number of records written.
        partitions: Optional per-partition record counts (offline sinks).
    """

    destination: str
    record_count: int
    partitions: dict[str, int] = field(default_factory=dict)


class Sink(abc.ABC):
    """Abstract output destination.

    Concrete sinks implement whichever of the two write paths they support and
    raise :class:`NotImplementedError` for the other (e.g. Kafka is
    streaming-only). Use as a context manager to guarantee resources close.
    """

    def __enter__(self) -> Sink:
        """Enter the runtime context and return the sink itself."""
        return self

    def __exit__(self, *exc: object) -> None:
        """Exit the runtime context, closing the sink."""
        self.close()

    @abc.abstractmethod
    def write_offline(self, records: list[dict[str, Any]], *, partition_key: str) -> WriteResult:
        """Write offline (batch) records partitioned by ``partition_key``.

        Args:
            records: The records to persist. Each is a flat mapping; a
                ``partition_key`` column must be present on every record.
            partition_key: Column name to partition the output by (e.g.
                ``event_date``).

        Returns:
            A :class:`WriteResult` describing what was written.
        """

    @abc.abstractmethod
    def write_stream(self, records: list[dict[str, Any]]) -> WriteResult:
        """Write streaming events in emission order.

        Args:
            records: The events to emit, already ordered.

        Returns:
            A :class:`WriteResult` describing what was written.
        """

    def close(self) -> None:  # noqa: B027 (intentional optional-override no-op default)
        """Release any held resources. Default is a no-op; override if needed."""
