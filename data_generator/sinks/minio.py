"""MinIO/S3 sink: writes offline Parquet objects to a bucket.

This simulates "another department's" source system that the Bronze ingestion
later reads from (store generated data externally). Credentials are
read from environment variables named in the config, never inlined. ``boto3`` is imported lazily so the base package works without it.
"""

from __future__ import annotations

import io
import os
from collections import defaultdict
from typing import Any

import pandas as pd

from data_generator.sinks.base import Sink, WriteResult


class MinioSink(Sink):
    """Write offline Parquet partitions to a MinIO/S3 bucket."""

    def __init__(
        self,
        *,
        bucket: str,
        prefix: str,
        endpoint_url_env: str = "MINIO_ENDPOINT_URL",
        access_key_env: str = "MINIO_ACCESS_KEY",
        secret_key_env: str = "MINIO_SECRET_KEY",
        region: str = "us-east-1",
    ) -> None:
        """Initialise the sink and open an S3 client.

        Args:
            bucket: Target bucket name (created if missing).
            prefix: Key prefix under the bucket for this dataset.
            endpoint_url_env: Env var holding the MinIO endpoint URL.
            access_key_env: Env var holding the access key.
            secret_key_env: Env var holding the secret key.
            region: S3 region label (arbitrary for MinIO).

        Raises:
            RuntimeError: If ``boto3`` is not installed or credentials are unset.
        """
        try:
            import boto3  # noqa: PLC0415 (lazy: optional dependency)
        except ImportError as exc:  # pragma: no cover - exercised only without boto3
            raise RuntimeError(
                "MinioSink requires boto3. Install with: uv add --optional external boto3"
            ) from exc

        endpoint_url = os.environ.get(endpoint_url_env)
        access_key = os.environ.get(access_key_env)
        secret_key = os.environ.get(secret_key_env)
        if not all([endpoint_url, access_key, secret_key]):
            raise RuntimeError(
                "MinIO credentials missing; set "
                f"{endpoint_url_env}, {access_key_env}, {secret_key_env}"
            )

        self._bucket = bucket
        self._prefix = prefix.strip("/")
        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
        )

    def _ensure_bucket(self) -> None:
        """Create the target bucket if it does not already exist."""
        existing = {b["Name"] for b in self._client.list_buckets().get("Buckets", [])}
        if self._bucket not in existing:
            self._client.create_bucket(Bucket=self._bucket)

    def write_offline(self, records: list[dict[str, Any]], *, partition_key: str) -> WriteResult:
        """Write Hive-partitioned Parquet objects into the bucket.

        Args:
            records: Flat record mappings including ``partition_key``.
            partition_key: Column to partition by.

        Returns:
            A :class:`WriteResult` with per-partition counts.
        """
        self._ensure_bucket()
        buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for record in records:
            buckets[str(record[partition_key])].append(record)

        partitions: dict[str, int] = {}
        for value, rows in buckets.items():
            buffer = io.BytesIO()
            # Partition column lives in the object key (Hive layout), not the body.
            # Coerce timestamps to microseconds: Spark's Parquet reader rejects
            # pyarrow's default nanosecond timestamps (TIMESTAMP(NANOS)).
            pd.DataFrame(rows).drop(columns=[partition_key]).to_parquet(
                buffer,
                index=False,
                coerce_timestamps="us",
                allow_truncated_timestamps=True,
            )
            buffer.seek(0)
            key = f"{self._prefix}/{partition_key}={value}/part-0.parquet"
            self._client.put_object(Bucket=self._bucket, Key=key, Body=buffer.getvalue())
            partitions[value] = len(rows)

        return WriteResult(
            destination=f"s3://{self._bucket}/{self._prefix}",
            record_count=len(records),
            partitions=dict(sorted(partitions.items())),
        )

    def write_stream(self, records: list[dict[str, Any]]) -> WriteResult:
        """Not supported: MinIO is the offline/batch external store.

        Raises:
            NotImplementedError: Always; use the Kafka sink for streaming.
        """
        raise NotImplementedError("MinioSink is offline-only; use KafkaSink for streaming")
