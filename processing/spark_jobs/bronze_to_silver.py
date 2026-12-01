"""Bronze -> Silver transformation — the DP2 ingest stage (part 1).

Silver (``stg_transactions``) is the cleansed, conformed layer: typed columns,
standardized string domains, invalid rows dropped. It stays in the Delta lake
(MinIO) partitioned by ``event_date``; the gold job reads from here.

Cleansing rules:
* Drop rows with a non-positive ``amount`` or a null ``event_timestamp`` /
  ``customer_id`` (cannot be attributed).
* Standardize the string domains: ``currency``/``payment_method`` upper/lower
  cased, ``city``/``merchant_category`` trimmed.
* Cast ``amount`` to ``decimal(12,2)`` (money) and keep the ingestion lineage.

Run:
    python3 -m processing.spark_jobs.bronze_to_silver
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session


def to_silver(df: DataFrame) -> DataFrame:
    """Cleanse and conform Bronze rows into the Silver schema."""
    cleaned = (
        df.where(F.col("amount") > 0)
        .where(F.col("event_timestamp").isNotNull())
        .where(F.col("customer_id").isNotNull())
        .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("payment_method", F.lower(F.trim("payment_method")))
        .withColumn("city", F.trim("city"))
        .withColumn("merchant_category", F.lower(F.trim("merchant_category")))
        .withColumn("silver_ts", F.current_timestamp())
        .withColumn("silver_job", F.lit("bronze_to_silver"))
    )
    return cleaned


def run(spark: SparkSession, settings: StorageSettings) -> int:
    """Read Bronze, cleanse to Silver, and write the Silver Delta table.

    Returns:
        Number of rows written to Silver.
    """
    bronze = spark.read.format("delta").load(settings.bronze_path)
    silver = to_silver(bronze)
    (
        silver.repartition("event_date")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("event_date")
        .save(settings.silver_path)
    )
    count = spark.read.format("delta").load(settings.silver_path).count()
    dropped = bronze.count() - count
    print(f"[silver] wrote {count} rows to {settings.silver_path} (dropped {dropped} invalid)")
    return count


def main() -> None:
    """Entry point: build the session and run the bronze->silver transform."""
    settings = load_storage_settings()
    spark = build_spark_session(
        "bronze_to_silver", settings, enable_aqe=True, shuffle_partitions=64
    )
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
