"""PostgreSQL (Gold data warehouse) JDBC helpers for the Spark jobs.

Connection parameters come from the environment (host/db from Airflow Variables,
user/password from the ``postgres-credentials`` k8s Secret), never inlined.
 Used by the silver->gold and feature jobs to write dim/fact/feat
tables and to run post-load index DDL (warehouse optimization).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # Imported only for type hints (strings under `from __future__ import
    # annotations`), so the settings loader is importable without pyspark.
    from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class WarehouseSettings:
    """Resolved PostgreSQL connection settings.

    Attributes:
        host: Database host (in-cluster service or localhost).
        port: Database port.
        database: Target database name.
        user: Database user (from env/secret).
        password: Database password (from env/secret).
        schema: Target schema for the Gold tables.
    """

    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str

    @property
    def jdbc_url(self) -> str:
        """Return the JDBC URL for the warehouse."""
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @property
    def jdbc_properties(self) -> dict[str, str]:
        """Return the JDBC connection properties for ``DataFrame.write.jdbc``."""
        return {
            "user": self.user,
            "password": self.password,
            "driver": "org.postgresql.Driver",
        }


def load_warehouse_settings() -> WarehouseSettings:
    """Build :class:`WarehouseSettings` from environment variables.

    Environment:
        POSTGRES_HOST: default ``postgres.data-platform.svc.cluster.local``.
        POSTGRES_PORT: default ``5432``.
        POSTGRES_DB / POSTGRES_USER / POSTGRES_PASSWORD: from the Secret.
        GOLD_SCHEMA: target schema (default ``gold``).

    Returns:
        A populated :class:`WarehouseSettings`.

    Raises:
        RuntimeError: If the database user/password are missing.
    """
    user = os.environ.get("POSTGRES_USER")
    password = os.environ.get("POSTGRES_PASSWORD")
    if not user or not password:
        raise RuntimeError("Set POSTGRES_USER and POSTGRES_PASSWORD before running gold jobs")

    # k8s injects service-link vars (e.g. POSTGRES_PORT=tcp://10.96.0.1:5432) for
    # a Service named "postgres", which shadow a plain port. Parse defensively.
    raw_port = os.environ.get("POSTGRES_PORT", "5432")
    try:
        port = int(raw_port)
    except ValueError:
        port = 5432

    return WarehouseSettings(
        host=os.environ.get("POSTGRES_HOST", "postgres.data-platform.svc.cluster.local"),
        port=port,
        database=os.environ.get("POSTGRES_DB", "fraud_warehouse"),
        user=user,
        password=password,
        schema=os.environ.get("GOLD_SCHEMA", "gold"),
    )


def execute_sql(spark: SparkSession, settings: WarehouseSettings, statement: str) -> None:
    """Run a single SQL statement against the warehouse via the JDBC driver.

    Used for DDL that Spark's DataFrame writer cannot express: creating the Gold
    schema and building indexes (warehouse optimization). Goes through
    the JVM's ``java.sql.DriverManager`` (py4j) so no extra Python driver is
    needed in the image.

    Args:
        spark: Active SparkSession (provides the JVM gateway).
        settings: Warehouse connection settings.
        statement: The SQL statement to execute.
    """
    jvm = spark._jvm  # noqa: SLF001 (py4j JVM gateway is the documented access path)
    conn = jvm.java.sql.DriverManager.getConnection(
        settings.jdbc_url, settings.user, settings.password
    )
    try:
        conn.createStatement().execute(statement)
    finally:
        conn.close()


def write_table(
    df: DataFrame,
    settings: WarehouseSettings,
    table: str,
    *,
    mode: str = "overwrite",
) -> None:
    """Write a DataFrame to a Gold warehouse table via JDBC.

    Args:
        df: DataFrame to write.
        settings: Warehouse connection settings.
        table: Unqualified table name (written into ``settings.schema``).
        mode: Spark save mode (``overwrite`` for full refresh).
    """
    (
        df.write.mode(mode)
        .option("truncate", "true")  # keep the table (and its indexes) on overwrite
        .option("batchsize", "5000")
        .jdbc(
            url=settings.jdbc_url,
            table=f"{settings.schema}.{table}",
            properties=settings.jdbc_properties,
        )
    )
