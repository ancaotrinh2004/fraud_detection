"""Offline feature table — the DP3 ingest stage.

Builds ``feat_customer_total_orders_90d``: per-customer order counts and spend
over the trailing 90 days, computed from the Silver transactions. Feature tables
carry ``event_timestamp`` (the as-of time the feature is valid for) and
``created`` (when the row was materialized) — these are also
what Feast reads.

Run:
    python3 -m processing.spark_jobs.offline_features
"""

from __future__ import annotations

# NB: the Spark runtime image ships Python 3.8, so use timezone.utc (datetime.UTC
# is 3.11+). Do not "modernize" this import.
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session
from processing.spark_jobs.warehouse import (
    WarehouseSettings,
    execute_sql,
    load_warehouse_settings,
    write_table,
)

#: Trailing window length for the feature, in days.
WINDOW_DAYS = 90

#: Index DDL for the feature table.
INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS ix_feat_cust_orders_90d_customer "
    "ON gold.feat_customer_total_orders_90d (customer_id)",
    "CREATE INDEX IF NOT EXISTS ix_feat_cust_orders_90d_event_ts "
    "ON gold.feat_customer_total_orders_90d (event_timestamp)",
)


def build_feature(silver: DataFrame, as_of: datetime, created: datetime) -> DataFrame:
    """Aggregate trailing-90-day order counts and spend per customer.

    Args:
        silver: Silver transactions DataFrame.
        as_of: The feature reference timestamp (window upper bound).
        created: Materialization timestamp.

    Returns:
        A DataFrame with the feature columns plus ``event_timestamp``/``created``.
    """
    window_start = F.lit(as_of).cast("timestamp") - F.expr(f"INTERVAL {WINDOW_DAYS} DAYS")
    windowed = silver.where(
        (F.col("event_timestamp") <= F.lit(as_of).cast("timestamp"))
        & (F.col("event_timestamp") > window_start)
    )
    return (
        windowed.groupBy("customer_id")
        .agg(
            F.count(F.lit(1)).alias("total_orders_90d"),
            F.sum("amount").cast("decimal(14,2)").alias("total_amount_90d"),
        )
        .withColumn("event_timestamp", F.lit(as_of).cast("timestamp"))
        .withColumn("created", F.lit(created).cast("timestamp"))
    )


def run(spark: SparkSession, storage: StorageSettings, warehouse: WarehouseSettings) -> int:
    """Build the feature table and load it into the warehouse.

    Returns:
        Number of feature rows written.
    """
    silver = spark.read.format("delta").load(storage.silver_path)
    # As-of = latest event in the data (feature is computed relative to it).
    as_of = silver.agg(F.max("event_timestamp")).collect()[0][0]
    created = datetime.now(timezone.utc)

    feature = build_feature(silver, as_of, created)

    execute_sql(spark, warehouse, f"CREATE SCHEMA IF NOT EXISTS {warehouse.schema}")
    write_table(feature, warehouse, "feat_customer_total_orders_90d")
    for ddl in INDEX_DDL:
        execute_sql(spark, warehouse, ddl)

    count = feature.count()
    print(f"[feature] wrote {count} rows to {warehouse.schema}.feat_customer_total_orders_90d")
    print(f"[feature] as_of={as_of}, window={WINDOW_DAYS}d")
    return count


def main() -> None:
    """Entry point: build the session and materialize the offline feature."""
    storage = load_storage_settings()
    warehouse = load_warehouse_settings()
    spark = build_spark_session("offline_features", storage, enable_aqe=True, shuffle_partitions=64)
    try:
        run(spark, storage, warehouse)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
