"""Offline feature validation — the DP3 validate stage.

Reads ``feat_customer_total_orders_90d`` back from PostgreSQL and asserts the
feature-table invariants, raising (and failing the Airflow task) on violation:

* Non-empty; one row per ``customer_id``.
* ``event_timestamp`` and ``created`` are never null (required by
  Feast).
* ``total_orders_90d`` >= 1 and ``total_amount_90d`` >= 0.

Run:
    python3 -m processing.spark_jobs.feature_validate
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark_jobs.settings import load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session
from processing.spark_jobs.warehouse import WarehouseSettings, load_warehouse_settings

FEATURE_TABLE = "feat_customer_total_orders_90d"


class ValidationError(RuntimeError):
    """Raised when a feature expectation fails (fails the Airflow task)."""


def validate(df: DataFrame) -> dict[str, int]:
    """Assert feature-table invariants, raising :class:`ValidationError` on failure.

    Returns:
        A metrics dict for logs.

    Raises:
        ValidationError: If any expectation fails.
    """
    row_count = df.count()
    if row_count == 0:
        raise ValidationError(f"{FEATURE_TABLE} is empty")

    distinct_customers = df.select("customer_id").distinct().count()
    if distinct_customers != row_count:
        raise ValidationError(
            f"{FEATURE_TABLE} has >1 row per customer: {row_count - distinct_customers} extra"
        )

    null_ts = df.filter(F.col("event_timestamp").isNull() | F.col("created").isNull()).count()
    if null_ts > 0:
        raise ValidationError(f"{null_ts} rows with null event_timestamp/created")

    bad_values = df.filter(
        (F.col("total_orders_90d") < 1) | (F.col("total_amount_90d") < 0)
    ).count()
    if bad_values > 0:
        raise ValidationError(f"{bad_values} rows with invalid feature values")

    metrics = {"row_count": row_count, "distinct_customers": distinct_customers}
    print(f"[feature-validate] OK: {metrics}")
    return metrics


def run(spark: SparkSession, warehouse: WarehouseSettings) -> dict[str, int]:
    """Load the feature table and validate it."""
    df = spark.read.jdbc(
        url=warehouse.jdbc_url,
        table=f"{warehouse.schema}.{FEATURE_TABLE}",
        properties=warehouse.jdbc_properties,
    )
    return validate(df)


def main() -> None:
    """Entry point: validate the offline feature table (raises on failure)."""
    storage = load_storage_settings()
    warehouse = load_warehouse_settings()
    spark = build_spark_session("feature_validate", storage, enable_aqe=True)
    try:
        run(spark, warehouse)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
