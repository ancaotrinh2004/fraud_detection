"""Runtime settings for the Spark offline jobs.

All storage locations and credentials come from the environment so the same job
runs unchanged locally (``localhost:9000``) and in-cluster
(``minio.data-platform.svc.cluster.local:9000``). Secrets are read from env vars
named here, never inlined.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class StorageSettings:
    """Resolved S3A locations and MinIO connection parameters.

    Attributes:
        endpoint: MinIO S3 endpoint URL.
        access_key: MinIO access key (from env).
        secret_key: MinIO secret key (from env).
        raw_path: S3A path of the raw external source (generator output).
        bronze_path: S3A path of the Bronze Delta table.
        silver_path: S3A path of the Silver (cleansed/conformed) Delta table.
        packages: Optional Maven coordinates for ``spark.jars.packages``.
    """

    endpoint: str
    access_key: str
    secret_key: str
    raw_path: str
    bronze_path: str
    silver_path: str
    packages: str | None

    @property
    def endpoint_host(self) -> str:
        """Return the endpoint without its scheme (S3A wants ``host:port``)."""
        return self.endpoint.split("://", 1)[-1]

    @property
    def ssl_enabled(self) -> bool:
        """Return whether the endpoint uses HTTPS."""
        return self.endpoint.startswith("https://")


def load_storage_settings() -> StorageSettings:
    """Build :class:`StorageSettings` from environment variables.

    Environment:
        MINIO_ENDPOINT_URL: e.g. ``http://localhost:9000``.
        MINIO_ACCESS_KEY / MINIO_SECRET_KEY: MinIO credentials.
        RAW_TRANSACTIONS_PATH: raw source (default ``s3a://raw-transactions/offline``).
        BRONZE_TRANSACTIONS_PATH: bronze Delta table
            (default ``s3a://lakehouse/bronze/raw_transactions``).
        SILVER_TRANSACTIONS_PATH: silver Delta table
            (default ``s3a://lakehouse/silver/stg_transactions``).
        SPARK_JARS_PACKAGES: optional Maven coordinates (delta + hadoop-aws) when
            the jars are not already on the Spark classpath.

    Returns:
        A populated :class:`StorageSettings`.

    Raises:
        RuntimeError: If MinIO credentials are missing.
    """
    access_key = os.environ.get("MINIO_ACCESS_KEY")
    secret_key = os.environ.get("MINIO_SECRET_KEY")
    if not access_key or not secret_key:
        raise RuntimeError("Set MINIO_ACCESS_KEY and MINIO_SECRET_KEY before running Spark jobs")

    return StorageSettings(
        endpoint=os.environ.get("MINIO_ENDPOINT_URL", "http://localhost:9000"),
        access_key=access_key,
        secret_key=secret_key,
        raw_path=os.environ.get("RAW_TRANSACTIONS_PATH", "s3a://raw-transactions/offline"),
        bronze_path=os.environ.get(
            "BRONZE_TRANSACTIONS_PATH", "s3a://lakehouse/bronze/raw_transactions"
        ),
        silver_path=os.environ.get(
            "SILVER_TRANSACTIONS_PATH", "s3a://lakehouse/silver/stg_transactions"
        ),
        packages=os.environ.get("SPARK_JARS_PACKAGES"),
    )
