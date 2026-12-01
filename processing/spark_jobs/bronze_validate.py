"""Bronze data-quality validation — the DP1 *validate* stage.

Runs a small set of hard expectations against the Bronze Delta table and raises
if any fail, which fails the Airflow task and blocks the pipeline. This is the
lightweight in-pipeline gate; the richer Great Expectations suite + data contract
lives with DataHub governance.

Checks:
* Bronze is non-empty.
* ``transaction_id`` is unique (the optimized job de-duplicated correctly).
* ``transaction_id`` / ``event_date`` are never null (key integrity).
* The v2 columns exist after schema-evolution handling.

Run:
    python -m processing.spark_jobs.bronze_validate
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.spark_jobs.settings import StorageSettings, load_storage_settings
from processing.spark_jobs.spark_session import build_spark_session

#: Columns that must exist in Bronze after schema-evolution handling.
REQUIRED_COLUMNS = (
    "transaction_id",
    "customer_id",
    "amount",
    "event_date",
    "device_type",
    "app_version",
    "channel",
)


class ValidationError(RuntimeError):
    """Raised when a Bronze expectation fails (fails the Airflow task)."""


def validate(df: DataFrame) -> dict[str, int]:
    """Run all Bronze expectations, raising :class:`ValidationError` on failure.

    Args:
        df: The Bronze DataFrame to validate.

    Returns:
        A metrics dict (row_count, distinct_transaction_ids, null_keys) for logs.

    Raises:
        ValidationError: If any expectation fails.
    """
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValidationError(f"Bronze is missing required columns: {missing}")

    row_count = df.count()
    if row_count == 0:
        raise ValidationError("Bronze table is empty")

    distinct_ids = df.select("transaction_id").distinct().count()
    if distinct_ids != row_count:
        raise ValidationError(
            f"Duplicate transaction_id in Bronze: {row_count - distinct_ids} duplicates"
        )

    null_keys = df.filter(F.col("transaction_id").isNull() | F.col("event_date").isNull()).count()
    if null_keys > 0:
        raise ValidationError(f"Null key columns in Bronze: {null_keys} rows")

    metrics = {
        "row_count": row_count,
        "distinct_transaction_ids": distinct_ids,
        "null_keys": null_keys,
    }
    print(f"[validate] Bronze OK: {metrics}")
    return metrics


def run(spark: SparkSession, settings: StorageSettings) -> dict[str, int]:
    """Load Bronze and validate it."""
    df = spark.read.format("delta").load(settings.bronze_path)
    return validate(df)


def main() -> None:
    """Entry point: validate the Bronze table (raises on failure)."""
    settings = load_storage_settings()
    spark = build_spark_session("bronze_validate", settings, enable_aqe=True)
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
