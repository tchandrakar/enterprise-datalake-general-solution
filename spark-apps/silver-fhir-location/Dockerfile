# syntax=docker/dockerfile:1.7

# =============================================================================
# silver-fhir-location image
#
# Multi-stage build:
#
#   1. builder  - JDK 21 + sbt 1.10. Pulls the spark-apps multi-project tree in,
#                 runs `sbt silver-fhir-location/assembly`, and emits a single
#                 fat-jar to /out.
#   2. runtime  - bitnamilegacy/spark:3.5.1 (matches docker-compose spark-master /
#                 worker). Runs as the unprivileged `spark` user (uid 1001),
#                 loads the fat-jar from /opt/lakehouse/, and invokes
#                 `spark-submit` against the streaming entry point.
#
# Build context expected:
#   The parent ./spark-apps directory (so the build can see the shared project/,
#   lakehouse-common/, build.sbt, etc.). docker-compose builds with
#   context: ./spark-apps and dockerfile: silver-fhir-location/Dockerfile.
#
#   docker build -f silver-fhir-location/Dockerfile -t hilabs/silver-fhir-location:dev .
#
# Runtime config flows in via env (see lakehouse-common Config + Spark + the
# AuditConfig env contract):
#   KAFKA_BOOTSTRAP_SERVERS, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
#   ICEBERG_JDBC_URL, ICEBERG_JDBC_USER, ICEBERG_JDBC_PASS,
#   AUDIT_JDBC_URL, AUDIT_JDBC_USER, AUDIT_JDBC_PASSWORD,
#   SILVER_LOCATION_ANCHOR_TABLE (default nppes_npi_monthly),
#   SILVER_LOCATION_SECONDARY_TABLE (default nppes_practice_location)
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1: builder
# -----------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-jammy AS builder

ARG SBT_VERSION=1.10.2
ENV SBT_OPTS="-Xms512m -Xmx2g -XX:+UseG1GC"

# Install sbt
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
      | tar -xz -C /opt \
 && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# Copy the parent project descriptors first to maximise Docker layer cache.
COPY project/ project/
COPY build.sbt .
COPY .scalafmt.conf .scalafmt.conf

# Then the source for this module + the shared library it depends on.
COPY lakehouse-common/ lakehouse-common/
COPY silver-fhir-location/ silver-fhir-location/

# Warm the resolver cache (fatal on error so the image stays trustworthy).
RUN sbt -batch update

# Assemble the silver-fhir-location fat-jar.
RUN sbt -batch "project silver-fhir-location" clean assembly \
 && mkdir -p /out \
 && cp silver-fhir-location/target/scala-*/silver-fhir-location-*.jar /out/silver-fhir-location.jar

# -----------------------------------------------------------------------------
# Stage 2: runtime
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jre-jammy

LABEL org.opencontainers.image.title="silver-fhir-location"
LABEL org.opencontainers.image.vendor="HiLabs"
LABEL org.opencontainers.image.description="NPPES Bronze -> FHIR R4/US Core Location (silver.fhir_location), MoR MERGE (Spark Structured Streaming)"
LABEL org.opencontainers.image.source="https://hilabs.atlassian.net"

# No public Spark image ships Scala 2.13 (bitnami/apache bundle scala-library
# 2.12, binary-incompatible with our 2.13 fat-jar -> NoSuchMethodError). Install
# the official Spark 3.5.1 Scala-2.13 distro instead.
ENV SPARK_HOME=/opt/spark \
    APP_HOME=/opt/lakehouse \
    PATH=/opt/spark/bin:$PATH \
    SPARK_MASTER_URL=spark://spark-master:7077 \
    SPARK_DRIVER_MEMORY=2g \
    SPARK_EXECUTOR_MEMORY=2g \
    SPARK_EXECUTOR_CORES=2 \
    APP_NAME=silver-fhir-location

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3-scala2.13.tgz -o /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && mv /opt/spark-3.5.1-bin-hadoop3-scala2.13 /opt/spark \
    && rm /tmp/spark.tgz

RUN mkdir -p ${APP_HOME}

COPY --from=builder /out/silver-fhir-location.jar ${APP_HOME}/silver-fhir-location.jar
COPY silver-fhir-location/src/main/resources/application.conf ${APP_HOME}/application.conf
COPY silver-fhir-location/src/main/resources/logback.xml      ${APP_HOME}/logback.xml

# Runs as root (uid 0 is in /etc/passwd, so Hadoop UGI login succeeds).
WORKDIR ${APP_HOME}

# spark-submit reads the runtime config from env via lakehouse-common.Config and
# the audit env contract. The class is the streaming entry point object.
ENTRYPOINT ["/bin/bash", "-lc", "\
  exec /opt/spark/bin/spark-submit \
    --master ${SPARK_MASTER_URL} \
    --deploy-mode client \
    --name silver-fhir-location \
    --class com.hilabs.lakehouse.silver.SilverFhirLocation.Main \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --executor-cores ${SPARK_EXECUTOR_CORES} \
    --conf spark.driver.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --conf spark.executor.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --files ${APP_HOME}/application.conf,${APP_HOME}/logback.xml \
    ${APP_HOME}/silver-fhir-location.jar \
"]
