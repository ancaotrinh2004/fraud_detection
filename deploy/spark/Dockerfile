# Spark jobs image — packages processing/spark_jobs into the platform Spark
# runtime so Airflow (KubernetesPodOperator) can run each stage as a pod.
#
# Multi-stage build: the builder stage installs the extra Python deps
# into an isolated prefix; the final stage copies only that prefix + the job code
# onto the slim Spark base, keeping the runtime layer small.
#
# The base apache/spark 3.5.x image ALREADY bundles pyspark + Hadoop + the S3A
# client, so we deliberately do NOT pip-install pyspark (it would re-download the
# ~400 MB package). We only add the small pure-Python `delta-spark` package with
# `--no-deps` (its pyspark dependency is already satisfied by the base) plus the
# Delta jars.
#
# Build (from repo root):
#   docker build -f deploy/spark/Dockerfile -t fraud/spark-jobs:0.1.0 .
#   kind load docker-image fraud/spark-jobs:0.1.0 --name fraud-detection

# --------------------------------------------------------------------------
# Stage 1 — builder: install the extra Python deps into an isolated prefix.
# --------------------------------------------------------------------------
FROM apache/spark:3.5.3-python3 AS builder

USER root
ARG DELTA_VERSION=3.2.0
# --no-deps: pyspark is already in the base image; only add the Delta Python API.
# --target keeps it path-independent so the runtime stage picks it up via
# PYTHONPATH regardless of the base python's site-packages layout.
RUN pip install --no-cache-dir --no-deps --target=/deps "delta-spark==${DELTA_VERSION}"

# --------------------------------------------------------------------------
# Stage 2 — runtime: slim Spark base + copied deps + job code + Delta jars.
# --------------------------------------------------------------------------
FROM apache/spark:3.5.3-python3

USER root
# Put pyspark (shipped under $SPARK_HOME/python, normally exposed by spark-submit)
# on PYTHONPATH so `python3 -m ...` can import it, alongside the app and deps.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app:/opt/deps:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

# Runtime jars, preloaded so jobs never need `--packages` (no Maven fetch at run
# time — works offline on Kind):
#   * Delta Lake 3.2 (compatible with Spark 3.5).
#   * hadoop-aws + aws-java-sdk-bundle for the S3A client (MinIO). Versions must
#     match the base image's Hadoop (3.3.4); the AWS SDK bundle is the version
#     hadoop-aws 3.3.4 was built against (1.12.262).
ARG DELTA_VERSION=3.2.0
ARG SCALA_VERSION=2.12
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.3
RUN set -eux; \
    cd /opt/spark/jars; \
    base="https://repo1.maven.org/maven2"; \
    curl -fSL "${base}/io/delta/delta-spark_${SCALA_VERSION}/${DELTA_VERSION}/delta-spark_${SCALA_VERSION}-${DELTA_VERSION}.jar" \
      -o "delta-spark_${SCALA_VERSION}-${DELTA_VERSION}.jar"; \
    curl -fSL "${base}/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
      -o "delta-storage-${DELTA_VERSION}.jar"; \
    curl -fSL "${base}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
      -o "hadoop-aws-${HADOOP_VERSION}.jar"; \
    curl -fSL "${base}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
      -o "aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"; \
    curl -fSL "${base}/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
      -o "postgresql-${POSTGRES_JDBC_VERSION}.jar"

# Copy the resolved Python packages from the builder stage (onto PYTHONPATH).
COPY --from=builder /deps /opt/deps

# Copy only the code needed at run time.
WORKDIR /app
COPY processing/ /app/processing/

USER 185
# Default command runs the optimized ingest; Airflow overrides `cmds` per stage.
ENTRYPOINT ["python3", "-m"]
CMD ["processing.spark_jobs.raw_to_bronze_optimized"]
