"""Silver -> Gold star schema — the DP2 ingest stage (part 2).

Builds the Gold dimensional model in PostgreSQL from the Silver Delta table:

* ``dim_customer`` (SCD2) — one row per customer version, with a surrogate key
  and ``valid_from_ts`` / ``valid_to_ts`` / ``is_current``.
* ``dim_merchant`` (SCD2) — one row per merchant version.
* ``fact_transaction`` — transaction-grain fact referencing the natural keys.

After loading, indexes are created for the data-warehouse optimization.
Naming: ``dim_`` / ``fact_`` in the Gold zone.

This is a full initial load: every dimension row is the current version
(``is_current = true``, open ``valid_to_ts``). The incremental SCD2 merge (expire
the old version, insert the new) is documented in ``docs/schema_design.md``.

Run:
    python3 -m processing.spark_jobs.silver_to_gold
"""

from __future__ import annotations

# NB: the Spark runtime image ships Python 3.8, so use timezone.utc (datetime.UTC
# is 3.11+). Do not "modernize" this import.
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session
from processing.spark_jobs.warehouse import (
    WarehouseSettings,
    execute_sql,
    load_warehouse_settings,
    write_table,
)

#: Post-load index DDL for the warehouse optimization.
INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS ix_fact_txn_customer ON gold.fact_transaction (customer_id)",
    "CREATE INDEX IF NOT EXISTS ix_fact_txn_merchant ON gold.fact_transaction (merchant_id)",
    "CREATE INDEX IF NOT EXISTS ix_fact_txn_event_date ON gold.fact_transaction (event_date)",
    "CREATE INDEX IF NOT EXISTS ix_dim_customer_current "
    "ON gold.dim_customer (customer_id) WHERE is_current",
    "CREATE INDEX IF NOT EXISTS ix_dim_merchant_current "
    "ON gold.dim_merchant (merchant_id) WHERE is_current",
)


def _mode_by_key(df: DataFrame, key: str, value: str, alias: str) -> DataFrame:
    """Return the most frequent ``value`` per ``key`` (mode), tie-broken by name."""
    counts = df.groupBy(key, value).count()
    ranked = Window.partitionBy(key).orderBy(F.desc("count"), F.asc(value))
    return (
        counts.withColumn("_rn", F.row_number().over(ranked))
        .where(F.col("_rn") == 1)
        .select(key, F.col(value).alias(alias))
    )


def build_dim_customer(silver: DataFrame, load_ts: datetime) -> DataFrame:
    """Build the SCD2 customer dimension (initial load, all current versions)."""
    home_city = _mode_by_key(silver, "customer_id", "city", "home_city")
    first_seen = silver.groupBy("customer_id").agg(
        F.min("event_date").alias("first_txn_date"),
        F.count(F.lit(1)).alias("lifetime_txn_count"),
    )
    dim = home_city.join(first_seen, "customer_id")
    surrogate = Window.orderBy("customer_id")
    return (
        dim.withColumn("customer_sk", F.row_number().over(surrogate))
        .withColumn("valid_from_ts", F.lit(load_ts).cast("timestamp"))
        .withColumn("valid_to_ts", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .select(
            "customer_sk",
            "customer_id",
            "home_city",
            "first_txn_date",
            "lifetime_txn_count",
            "valid_from_ts",
            "valid_to_ts",
            "is_current",
        )
    )


def build_dim_merchant(silver: DataFrame, load_ts: datetime) -> DataFrame:
    """Build the SCD2 merchant dimension (initial load, all current versions)."""
    category = _mode_by_key(silver, "merchant_id", "merchant_category", "merchant_category")
    city = _mode_by_key(silver, "merchant_id", "city", "merchant_city")
    dim = category.join(city, "merchant_id")
    surrogate = Window.orderBy("merchant_id")
    return (
        dim.withColumn("merchant_sk", F.row_number().over(surrogate))
        .withColumn("valid_from_ts", F.lit(load_ts).cast("timestamp"))
        .withColumn("valid_to_ts", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .select(
            "merchant_sk",
            "merchant_id",
            "merchant_category",
            "merchant_city",
            "valid_from_ts",
            "valid_to_ts",
            "is_current",
        )
    )


def build_fact_transaction(silver: DataFrame) -> DataFrame:
    """Build the transaction-grain fact table."""
    return silver.select(
        "transaction_id",
        "customer_id",
        "merchant_id",
        "product_id",
        "amount",
        "currency",
        "payment_method",
        "event_timestamp",
        "event_date",
        "ingest_ts",
    )


def run(
    spark: SparkSession, storage: StorageSettings, warehouse: WarehouseSettings
) -> dict[str, int]:
    """Build and load the Gold star schema; return per-table row counts."""
    load_ts = datetime.now(timezone.utc)
    silver = spark.read.format("delta").load(storage.silver_path)

    dim_customer = build_dim_customer(silver, load_ts)
    dim_merchant = build_dim_merchant(silver, load_ts)
    fact = build_fact_transaction(silver)

    # Ensure the target schema exists (Spark's JDBC writer will not create it).
    execute_sql(spark, warehouse, f"CREATE SCHEMA IF NOT EXISTS {warehouse.schema}")

    write_table(dim_customer, warehouse, "dim_customer")
    write_table(dim_merchant, warehouse, "dim_merchant")
    write_table(fact, warehouse, "fact_transaction")

    # Warehouse optimization: build indexes after the bulk load.
    for ddl in INDEX_DDL:
        execute_sql(spark, warehouse, ddl)

    counts = {
        "dim_customer": dim_customer.count(),
        "dim_merchant": dim_merchant.count(),
        "fact_transaction": fact.count(),
    }
    print(f"[gold] loaded {warehouse.schema}: {counts}")
    print(f"[gold] created {len(INDEX_DDL)} indexes on gold tables")
    return counts


def main() -> None:
    """Entry point: build the session and load the Gold star schema."""
    storage = load_storage_settings()
    warehouse = load_warehouse_settings()
    spark = build_spark_session("silver_to_gold", storage, enable_aqe=True, shuffle_partitions=64)
    try:
        run(spark, storage, warehouse)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
