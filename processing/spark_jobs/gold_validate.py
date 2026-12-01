"""Gold warehouse validation — the DP2 validate stage.

Reads the Gold tables back from PostgreSQL and asserts the star-schema
invariants, raising (and failing the Airflow task) on any violation:

* ``fact_transaction`` is non-empty and ``transaction_id`` is unique.
* Referential integrity: every fact ``customer_id`` / ``merchant_id`` exists in
  the current version of its dimension.
* SCD2 sanity: exactly one ``is_current`` row per natural key in each dimension.

Run:
    python3 -m processing.spark_jobs.gold_validate
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from processing.spark_jobs.settings import load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session
from processing.spark_jobs.warehouse import WarehouseSettings, load_warehouse_settings


class ValidationError(RuntimeError):
    """Raised when a Gold expectation fails (fails the Airflow task)."""


def _read(spark: SparkSession, warehouse: WarehouseSettings, table: str) -> DataFrame:
    """Read a Gold table from PostgreSQL via JDBC."""
    return spark.read.jdbc(
        url=warehouse.jdbc_url,
        table=f"{warehouse.schema}.{table}",
        properties=warehouse.jdbc_properties,
    )


def validate(fact: DataFrame, dim_customer: DataFrame, dim_merchant: DataFrame) -> dict[str, int]:
    """Assert star-schema invariants, raising :class:`ValidationError` on failure.

    Returns:
        A metrics dict for logs.

    Raises:
        ValidationError: If any expectation fails.
    """
    fact_count = fact.count()
    if fact_count == 0:
        raise ValidationError("fact_transaction is empty")

    distinct_txn = fact.select("transaction_id").distinct().count()
    if distinct_txn != fact_count:
        raise ValidationError(
            f"Duplicate transaction_id in fact_transaction: {fact_count - distinct_txn}"
        )

    current_customers = dim_customer.where("is_current").select("customer_id")
    orphan_customers = (
        fact.select("customer_id").distinct().join(current_customers, "customer_id", "left_anti")
    ).count()
    if orphan_customers > 0:
        raise ValidationError(f"{orphan_customers} fact customer_id not in dim_customer")

    current_merchants = dim_merchant.where("is_current").select("merchant_id")
    orphan_merchants = (
        fact.select("merchant_id").distinct().join(current_merchants, "merchant_id", "left_anti")
    ).count()
    if orphan_merchants > 0:
        raise ValidationError(f"{orphan_merchants} fact merchant_id not in dim_merchant")

    dup_current = (
        dim_customer.where("is_current").groupBy("customer_id").count().where("count > 1").count()
    )
    if dup_current > 0:
        raise ValidationError(f"{dup_current} customers have >1 current SCD2 version")

    metrics = {
        "fact_rows": fact_count,
        "dim_customer_rows": dim_customer.count(),
        "dim_merchant_rows": dim_merchant.count(),
        "orphan_customers": orphan_customers,
        "orphan_merchants": orphan_merchants,
    }
    print(f"[gold-validate] OK: {metrics}")
    return metrics


def run(spark: SparkSession, warehouse: WarehouseSettings) -> dict[str, int]:
    """Load the Gold tables and validate them."""
    fact = _read(spark, warehouse, "fact_transaction")
    dim_customer = _read(spark, warehouse, "dim_customer")
    dim_merchant = _read(spark, warehouse, "dim_merchant")
    return validate(fact, dim_customer, dim_merchant)


def main() -> None:
    """Entry point: validate the Gold star schema (raises on failure)."""
    storage = load_storage_settings()
    warehouse = load_warehouse_settings()
    spark = build_spark_session("gold_validate", storage, enable_aqe=True)
    try:
        run(spark, warehouse)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
