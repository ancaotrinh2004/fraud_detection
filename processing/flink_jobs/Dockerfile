# Multi-stage image for the PyFlink streaming feature job, run by the Flink
# Kubernetes Operator. The same image also runs the transaction producer
# (`python -m data_generator streaming ...`) as a one-off k8s Job, so it bundles
# both the `processing` and `data_generator` packages plus kafka-python.
#
# Build from the REPO ROOT:
#   docker build -f processing/flink_jobs/Dockerfile -t fraud/flink-job:0.2.0 .
#
# Why multi-stage: apache-flink pulls native wheels (pemja,
# grpcio) that need a C toolchain to build. The `builder` stage installs the
# Python deps WITH gcc/python-dev into a self-contained `--target` directory; the
# runtime stage copies only that directory, so the final image ships no compiler.
#
# Image size:
#   * single-stage equivalent (gcc + headers left in): ~1.7 GB
#   * this multi-stage build (compiler dropped):        ~1.5 GB

# ---------------------------------------------------------------------------
# Stage 1 — builder: compile/install the Python dependency tree.
# ---------------------------------------------------------------------------
FROM flink:1.20.5 AS builder

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip python3-dev gcc \
    && rm -rf /var/lib/apt/lists/*

# Install into a relocatable target dir (copied wholesale into the runtime).
COPY processing/flink_jobs/requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir --target=/opt/flink/pydeps -r /tmp/requirements.txt

# ---------------------------------------------------------------------------
# Stage 2 — runtime: Flink engine + python + the prebuilt deps and app code.
# ---------------------------------------------------------------------------
FROM flink:1.20.5

USER root

# Python 3 runtime only (no compiler) for PyFlink.
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 curl \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf /usr/bin/python3 /usr/bin/python

# Kafka connector uber-JAR on the Flink classpath so KafkaSource/KafkaSink load
# without a runtime FLINK_KAFKA_CONNECTOR_JAR.
RUN curl -fSL -o /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar

# Prebuilt Python deps from the builder stage.
COPY --from=builder /opt/flink/pydeps /opt/flink/pydeps

# Application code: both packages the image can run.
COPY processing/ /opt/flink/usrlib/processing/
COPY data_generator/ /opt/flink/usrlib/data_generator/

# usrlib holds the app packages; pydeps holds the installed third-party deps.
ENV PYTHONPATH=/opt/flink/usrlib:/opt/flink/pydeps

# NOTE: the PyFlink driver jar used by the FlinkDeployment jarURI is the base
# image's /opt/flink/opt/flink-python-1.20.5.jar. Do NOT copy a second
# flink-python*.jar into /opt/flink/lib — Flink errors "Found 2 flink-python jar".
