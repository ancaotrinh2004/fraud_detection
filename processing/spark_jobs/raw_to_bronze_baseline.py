"""Baseline raw -> Bronze ingest job (NO optimization).

This is the deliberately naive version used as the comparison point for the
optimized job. It reproduces the classic mistakes so the Spark UI shows the pain:

* AQE disabled + default 200 shuffle partitions -> skewed, uneven tasks.
* ``spark.read.parquet`` WITHOUT ``mergeSchema`` -> the v2 columns
  (``device_type``, ``app_version``, ``channel``) added at ``evolution_day`` are
  silently dropped because the inferred schema comes from one arbitrary file
  (schema-evolution data loss).
* No de-duplication -> the injected +2% duplicate rows land in Bronze.

Run:
    python -m processing.spark_jobs.raw_to_bronze_baseline
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session


def read_raw(spark: SparkSession, settings: StorageSettings) -> DataFrame:
    """Read the raw Hive-partitioned parquet from MinIO (no schema merge)."""
    return spark.read.parquet(settings.raw_path)


def to_bronze(df: DataFrame) -> DataFrame:
    """Add minimal ingestion metadata; no cleaning is performed (baseline)."""
    return df.withColumn("ingest_ts", F.current_timestamp()).withColumn(
        "ingest_job", F.lit("raw_to_bronze_baseline")
    )


def run(spark: SparkSession, settings: StorageSettings) -> int:
    """Execute the baseline ingest and return the Bronze row count.

    Args:
        spark: Active SparkSession.
        settings: Resolved storage settings.

    Returns:
        Number of rows written to the Bronze table (duplicates included).
    """
    raw = read_raw(spark, settings)
    bronze = to_bronze(raw)
    (
        bronze.write.format("delta")
        .mode("overwrite")
        .partitionBy("event_date")
        .save(settings.bronze_path)
    )
    count = spark.read.format("delta").load(settings.bronze_path).count()
    print(f"[baseline] wrote {count} rows to {settings.bronze_path}")
    print(f"[baseline] bronze columns: {bronze.columns}")
    return count


def main() -> None:
    """Entry point: build the un-optimized session and run the ingest."""
    settings = load_storage_settings()
    spark = build_spark_session(
        "raw_to_bronze_baseline",
        settings,
        enable_aqe=False,  # baseline: AQE off, default 200 shuffle partitions
    )
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
