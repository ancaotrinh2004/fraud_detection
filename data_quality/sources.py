"""Load the real lakehouse data for Great Expectations validation.

All connection parameters come from the environment (the same variables as the
Spark jobs and ``.env``), never inlined. For convenience when run
locally, a ``.env`` at the repo root is loaded automatically if present.

Sources:
    * **Bronze** — the ``stg``/``raw`` Delta table in MinIO, read with delta-rs
      (``deltalake``) straight into pandas — no Spark/JVM needed.
    * **Gold + feature** — the star-schema and feature tables in PostgreSQL, read
      with SQLAlchemy + pandas.
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

#: Repo root (two levels up from this file: data_quality/sources.py -> repo).
REPO_ROOT = Path(__file__).resolve().parent.parent


def load_dotenv(path: Path | None = None) -> None:
    """Load ``KEY=VALUE`` lines from a ``.env`` file into ``os.environ``.

    Existing environment variables are not overwritten. Missing file is a no-op.

    Args:
        path: Path to the ``.env`` file (defaults to the repo-root ``.env``).
    """
    env_path = path or (REPO_ROOT / ".env")
    if not env_path.exists():
        return
    for line in env_path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def _require(name: str) -> str:
    """Return an environment variable or raise a helpful error."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set (source ./.env first).")
    return value


def _minio_storage_options() -> dict[str, str]:
    """Build delta-rs S3 storage options from the MinIO environment."""
    endpoint = os.environ.get("MINIO_ENDPOINT_URL", "http://localhost:9000")
    return {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_ACCESS_KEY_ID": _require("MINIO_ACCESS_KEY"),
        "AWS_SECRET_ACCESS_KEY": _require("MINIO_SECRET_KEY"),
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true" if endpoint.startswith("http://") else "false",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def load_bronze() -> pd.DataFrame:
    """Load the Bronze Delta table from MinIO into a pandas DataFrame."""
    from deltalake import DeltaTable

    # settings.py default is s3a://...; delta-rs wants the s3:// scheme.
    path = os.environ.get(
        "BRONZE_TRANSACTIONS_PATH", "s3a://lakehouse/bronze/raw_transactions"
    ).replace("s3a://", "s3://", 1)
    table = DeltaTable(path, storage_options=_minio_storage_options())
    return table.to_pandas()


def _warehouse_engine():
    """Build a SQLAlchemy engine for the Gold PostgreSQL warehouse."""
    from sqlalchemy import create_engine

    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "fraud_warehouse")
    user = _require("POSTGRES_USER")
    password = _require("POSTGRES_PASSWORD")
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")


def load_gold_table(table: str) -> pd.DataFrame:
    """Load a ``gold.<table>`` warehouse table into a pandas DataFrame."""
    engine = _warehouse_engine()
    try:
        return pd.read_sql(f"SELECT * FROM gold.{table}", engine)
    finally:
        engine.dispose()
