"""Optimized raw -> Bronze ingest job.

Handles skew, high cardinality, schema evolution and duplicates, each with an
explanation.

Each optimization is isolated in its own function so the doc can point at the
exact code that fixes each injected problem:

* ``read_raw_merge_schema``  -> **schema evolution**: ``mergeSchema=true`` unions
  the v1 and v2 partition schemas, so old partitions get null-filled v2 columns
  instead of the columns being dropped.
* ``deduplicate``            -> **duplicates**: drop exact duplicates on the
  business key ``transaction_id`` (the +2% injected rows).
* ``skew_safe_city_metrics`` -> **skew**: the city distribution is dominated by
  Ho_Chi_Minh (~40%). A plain ``groupBy(city)`` creates one giant reduce task.
  We salt the key so the hot city is spread across ``SALT_BUCKETS`` tasks, then
  re-aggregate — combined with AQE skew-join handling.
* ``approx_id_cardinality``  -> **high cardinality**: use ``approx_count_distinct``
  (HyperLogLog) instead of ``countDistinct`` to profile the 120k-customer /
  45k-product id space without an exact, memory-heavy shuffle. Bronze is
  partitioned by ``event_date`` only — never by a high-cardinality id.

Run:
    python -m processing.spark_jobs.raw_to_bronze_optimized
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session

#: Number of salt buckets used to spread the skewed city key across tasks.
SALT_BUCKETS = 16

#: v2 columns added at ``evolution_day`` — asserted present after schema merge.
V2_COLUMNS = ("device_type", "app_version", "channel")

#: High-cardinality id columns profiled with approx_count_distinct.
ID_COLUMNS = ("customer_id", "product_id", "merchant_id", "device_id")


def read_raw_merge_schema(spark: SparkSession, settings: StorageSettings) -> DataFrame:
    """Read raw parquet with schema merge so v1+v2 partitions align.

    ``mergeSchema=true`` makes Spark union every partition's schema; partitions
    written before ``evolution_day`` (schema v1) receive nulls for the v2
    columns instead of the columns being dropped.
    """
    return spark.read.option("mergeSchema", "true").parquet(settings.raw_path)


def deduplicate(df: DataFrame) -> DataFrame:
    """Drop the injected duplicate rows on the business key ``transaction_id``."""
    return df.dropDuplicates(["transaction_id"])


def approx_id_cardinality(df: DataFrame) -> dict[str, int]:
    """Profile high-cardinality id columns with HyperLogLog (cheap, no big shuffle).

    Returns:
        Mapping of id column -> approximate distinct count.
    """
    aggs = [F.approx_count_distinct(c).alias(c) for c in ID_COLUMNS if c in df.columns]
    row = df.agg(*aggs).collect()[0].asDict()
    return {k: int(v) for k, v in row.items()}


def skew_safe_city_metrics(df: DataFrame) -> DataFrame:
    """Count transactions per city without a single hot reduce task.

    The city distribution is heavily skewed (Ho_Chi_Minh ~40%). We add a random
    salt so the hot key is partially aggregated across ``SALT_BUCKETS`` tasks,
    then sum the partials. AQE skew-join handling (enabled in the session)
    complements this at shuffle time.

    Returns:
        A DataFrame of ``city``, ``n`` ordered by count descending.
    """
    salted = df.withColumn("_salt", (F.rand() * SALT_BUCKETS).cast("int"))
    partial = salted.groupBy("city", "_salt").count()
    return partial.groupBy("city").agg(F.sum("count").alias("n")).orderBy(F.desc("n"))


def to_bronze(df: DataFrame) -> DataFrame:
    """Add ingestion metadata and guarantee the v2 columns exist (null-filled)."""
    for col in V2_COLUMNS:
        if col not in df.columns:
            df = df.withColumn(col, F.lit(None).cast("string"))
    return df.withColumn("ingest_ts", F.current_timestamp()).withColumn(
        "ingest_job", F.lit("raw_to_bronze_optimized")
    )


def run(spark: SparkSession, settings: StorageSettings) -> int:
    """Execute the optimized ingest and return the de-duplicated Bronze count.

    Args:
        spark: Active SparkSession (AQE enabled).
        settings: Resolved storage settings.

    Returns:
        Number of rows written to Bronze after de-duplication.
    """
    raw = read_raw_merge_schema(spark, settings)
    raw_count = raw.count()

    deduped = deduplicate(raw)
    bronze = to_bronze(deduped)

    # Profile the injected problems (for the logs).
    cardinality = approx_id_cardinality(bronze)
    top_cities = skew_safe_city_metrics(bronze).limit(5).collect()

    # Partition by event_date only (uniform ~5k/day) — never by a high-card id.
    # repartition ensures one balanced write task per date partition.
    (
        bronze.repartition("event_date")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("event_date")
        .save(settings.bronze_path)
    )

    count = spark.read.format("delta").load(settings.bronze_path).count()
    print(f"[optimized] raw rows={raw_count}, bronze rows (deduped)={count}")
    print(f"[optimized] removed {raw_count - count} duplicate rows")
    print(f"[optimized] approx distinct ids: {cardinality}")
    print(f"[optimized] top cities (skew-safe): {[(r['city'], r['n']) for r in top_cities]}")
    print(f"[optimized] bronze columns: {bronze.columns}")
    return count


def main() -> None:
    """Entry point: build the AQE-enabled session and run the optimized ingest."""
    settings = load_storage_settings()
    spark = build_spark_session(
        "raw_to_bronze_optimized",
        settings,
        enable_aqe=True,
        shuffle_partitions=64,  # right-sized for the laptop-scale dataset
    )
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
