# syntax=docker/dockerfile:1.7

# =============================================================================
# silver-fhir-healthcare-service image
#
# Multi-stage build:
#
#   1. builder  - JDK 17 + sbt 1.10. Pulls the spark-apps multi-project tree in,
#                 runs `sbt silver-fhir-healthcare-service/assembly`, and emits a
#                 single fat-jar to /out.
#   2. runtime  - bitnamilegacy/spark:3.5.1 (matches docker-compose spark-master /
#                 worker). Runs as the unprivileged `spark` user (uid 1001),
#                 loads the fat-jar from /opt/lakehouse, and invokes
#                 `spark-submit` against com.hilabs...healthcareservice.Main.
#
# Build context expected:
#   The parent ./spark-apps directory (so the build sees the shared project/,
#   lakehouse-common/, build.sbt, etc.). docker-compose builds with
#   context: ./spark-apps and dockerfile: silver-fhir-healthcare-service/Dockerfile.
#
#   NOTE: the `dependsOn(lakehouse-common)` edge + this project's stanza live in
#   the parent build.sbt (wired by the integration phase). The `sbt
#   silver-fhir-healthcare-service/assembly` invocation below resolves that edge
#   from the aggregated build — same pattern as the other transformer Dockerfiles.
#
# Runtime config flows in via env (see lakehouse-common Config + AuditConfig):
#   KAFKA_BOOTSTRAP_SERVERS, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
#   ICEBERG_JDBC_URL, ICEBERG_JDBC_USER, ICEBERG_JDBC_PASS,
#   AUDIT_JDBC_URL, AUDIT_JDBC_USER, AUDIT_JDBC_PASSWORD,
#   SILVER_TRIGGER, SILVER_MAX_FILES, STREAM_FROM_TS
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1: builder
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jdk-jammy AS builder

ARG SBT_VERSION=1.10.1
ENV SBT_OPTS="-Xms512m -Xmx2g -XX:+UseG1GC"

# Install sbt
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates gnupg \
 && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
      | tar -xz -C /opt \
 && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# Copy the parent project descriptors first to maximise Docker layer cache.
COPY project/ project/
COPY build.sbt .
COPY .scalafmt.conf .scalafmt.conf

# Then the source for the relevant sub-projects + lakehouse-common.
COPY lakehouse-common/ lakehouse-common/
COPY silver-fhir-healthcare-service/ silver-fhir-healthcare-service/

# Warm the resolver cache (errors here are fatal so the image stays trustworthy).
RUN sbt -batch update

# Assemble the fat-jar.
RUN sbt -batch "project silver-fhir-healthcare-service" clean assembly \
 && mkdir -p /out \
 && cp silver-fhir-healthcare-service/target/scala-*/silver-fhir-healthcare-service-*.jar \
       /out/silver-fhir-healthcare-service.jar

# -----------------------------------------------------------------------------
# Stage 2: runtime
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jre-jammy

LABEL org.opencontainers.image.title="silver-fhir-healthcare-service"
LABEL org.opencontainers.image.vendor="HiLabs"
LABEL org.opencontainers.image.description="DAC -> FHIR HealthcareService Silver transformer (Spark Structured Streaming)"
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
    APP_NAME=silver-fhir-healthcare-service

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3-scala2.13.tgz -o /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && mv /opt/spark-3.5.1-bin-hadoop3-scala2.13 /opt/spark \
    && rm /tmp/spark.tgz

RUN mkdir -p ${APP_HOME}

COPY --from=builder /out/silver-fhir-healthcare-service.jar ${APP_HOME}/silver-fhir-healthcare-service.jar
COPY silver-fhir-healthcare-service/src/main/resources/application.conf ${APP_HOME}/application.conf
COPY silver-fhir-healthcare-service/src/main/resources/logback.xml      ${APP_HOME}/logback.xml

# Runs as root (uid 0 is in /etc/passwd, so Hadoop UGI login succeeds).
WORKDIR ${APP_HOME}

# `spark-submit` reads runtime config from env via lakehouse-common.Config and
# the audit sink from AuditConfig. This service runs exactly one resource
# transform, so there is no table selector flag.
ENTRYPOINT ["/bin/bash", "-lc", "\
  exec /opt/spark/bin/spark-submit \
    --master ${SPARK_MASTER_URL} \
    --deploy-mode client \
    --name silver-fhir-healthcare-service \
    --class com.hilabs.lakehouse.silver.SilverFhirHealthcareService.Main \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --executor-cores ${SPARK_EXECUTOR_CORES} \
    --conf spark.driver.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --conf spark.executor.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --files ${APP_HOME}/application.conf,${APP_HOME}/logback.xml \
    ${APP_HOME}/silver-fhir-healthcare-service.jar \
"]
