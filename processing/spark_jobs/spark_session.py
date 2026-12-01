"""SparkSession factory wired for Delta Lake + MinIO (S3A).

The offline jobs share one builder so their only difference is *optimization
settings*, not boilerplate. ``build_spark_session`` exposes the knobs that the
baseline vs optimized jobs toggle (AQE, shuffle partitions) so the
before/after comparison is a one-line change.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from processing.spark_jobs.settings import StorageSettings


def build_spark_session(
    app_name: str,
    settings: StorageSettings,
    *,
    enable_aqe: bool = True,
    shuffle_partitions: int | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Delta + MinIO.

    Args:
        app_name: Spark application name (shows in the Spark UI).
        settings: Resolved storage settings (endpoint, creds, paths).
        enable_aqe: Enable Adaptive Query Execution + skew-join handling. The
            baseline job passes ``False`` to expose the un-optimized behaviour.
        shuffle_partitions: Override ``spark.sql.shuffle.partitions``. ``None``
            keeps Spark's default (200) — used by the baseline job.

    Returns:
        A ready :class:`~pyspark.sql.SparkSession`.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        # --- Delta Lake ---
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # --- MinIO / S3A ---
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", settings.endpoint_host)
        .config("spark.hadoop.fs.s3a.access.key", settings.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(settings.ssl_enabled).lower())
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # --- Adaptive Query Execution (skew handling lives here) ---
        .config("spark.sql.adaptive.enabled", str(enable_aqe).lower())
        .config("spark.sql.adaptive.coalescePartitions.enabled", str(enable_aqe).lower())
        .config("spark.sql.adaptive.skewJoin.enabled", str(enable_aqe).lower())
    )

    if shuffle_partitions is not None:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))

    if settings.packages:
        # Only needed when delta + hadoop-aws jars are not already on the
        # classpath (e.g. plain pyspark). The platform Spark image bundles them.
        builder = builder.config("spark.jars.packages", settings.packages)

    return builder.getOrCreate()
