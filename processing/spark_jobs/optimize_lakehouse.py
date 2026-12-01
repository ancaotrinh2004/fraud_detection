"""Lakehouse storage optimization (Delta compaction and Z-order).

Delta writes produce many small files (one per shuffle task per partition). This
job runs two Delta optimizations and reports the before/after file counts so the
improvement is measurable:

* **Compaction** (``OPTIMIZE``) — coalesces small files into ~128 MB files,
  cutting the file count and the per-query planning + open overhead.
* **Z-Ordering** on ``customer_id`` — co-locates rows with nearby customer ids in
  the same files so customer-filtered reads skip most files (data skipping).

Run:
    python -m processing.spark_jobs.optimize_lakehouse
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session


def count_data_files(spark: SparkSession, table_path: str) -> int:
    """Return the number of active data files in a Delta table.

    Uses the table ``DESCRIBE DETAIL`` metadata (``numFiles``) so the count
    reflects the transaction log, not a filesystem listing.
    """
    detail = DeltaTable.forPath(spark, table_path).detail().collect()[0]
    return int(detail["numFiles"])


def optimize(spark: SparkSession, table_path: str, zorder_by: str = "customer_id") -> None:
    """Compact small files and Z-order the table.

    Args:
        spark: Active SparkSession.
        table_path: S3A path of the Delta table.
        zorder_by: Column to Z-order by for data skipping.
    """
    table = DeltaTable.forPath(spark, table_path)
    table.optimize().executeZOrderBy(zorder_by)


def run(spark: SparkSession, settings: StorageSettings) -> tuple[int, int]:
    """Optimize the Bronze table and return (files_before, files_after).

    Returns:
        A tuple of the active data-file count before and after optimization.
    """
    before = count_data_files(spark, settings.bronze_path)
    optimize(spark, settings.bronze_path)
    after = count_data_files(spark, settings.bronze_path)
    print(f"[optimize] {settings.bronze_path}: files {before} -> {after}")
    return before, after


def main() -> None:
    """Entry point: compact + Z-order the Bronze table."""
    settings = load_storage_settings()
    spark = build_spark_session("optimize_lakehouse", settings, enable_aqe=True)
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
