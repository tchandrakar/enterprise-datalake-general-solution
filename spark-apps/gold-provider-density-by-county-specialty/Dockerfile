# syntax=docker/dockerfile:1.7
# =============================================================================
# gold-provider-density-by-county-specialty image — STANDALONE Spark Structured
# Streaming service.
#
# Multi-stage build:
#   1. builder  - JDK 21 + sbt 1.10.2. Compiles + assembles the standalone
#                 gold-provider-density-by-county-specialty fat-jar (which depends
#                 on the sibling lakehouse-common via a ProjectRef). Emits one jar
#                 to /out.
#   2. runtime  - bitnamilegacy/spark:3.5.1 (matches docker-compose spark-master /
#                 worker). Runs as the unprivileged `spark` user (uid 1001),
#                 loads the fat-jar from /opt/lakehouse/, and invokes spark-submit
#                 against lakehouse.gold.provider_density_by_county_specialty.
#
# Build context expected:
#   The parent ./spark-apps directory (so the build can see lakehouse-common/
#   AND gold-provider-density-by-county-specialty/). docker-compose builds with
#   context: ./spark-apps and dockerfile: gold-provider-density-by-county-specialty/Dockerfile.
#
# Runtime config flows in via env (see lakehouse-common Config + Spark + audit):
#   KAFKA_BOOTSTRAP_SERVERS, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
#   ICEBERG_JDBC_URL, ICEBERG_JDBC_USER, ICEBERG_JDBC_PASS,
#   AUDIT_JDBC_URL, AUDIT_JDBC_USER, AUDIT_JDBC_PASSWORD, AUDIT_ENABLED,
#   GOLD_TRIGGER, GOLD_MAX_OFFSETS_PER_TRIGGER, GOLD_SHUFFLE_PARTITIONS
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1: builder
# -----------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-jammy AS builder

ARG SBT_VERSION=1.10.2
ENV SBT_OPTS="-Xms512m -Xmx2g -XX:+UseG1GC"

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates bash tar gzip \
 && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
      | tar -xz -C /opt \
 && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# 1. Parent build descriptors first (maximise Docker layer cache on dependency
#    resolution). This module is a sub-project of the spark-apps aggregate; the
#    project graph, the dependsOn(lakehouse-common) edge, the shared deps
#    (project/Dependencies.scala) and the assembly settings all live in the
#    parent ../build.sbt. The fat-jar is built via `sbt "project gold-provider-density-by-county-specialty" assembly`.
COPY project/                  project/
COPY build.sbt                 build.sbt
COPY .scalafmt.conf            .scalafmt.conf
COPY lakehouse-common/build.sbt  lakehouse-common/build.sbt
COPY gold-provider-density-by-county-specialty/build.sbt  gold-provider-density-by-county-specialty/build.sbt

RUN sbt -no-colors -batch update || true

# 2. Sources: the shared library + this module.
COPY lakehouse-common/  lakehouse-common/
COPY gold-provider-density-by-county-specialty/  gold-provider-density-by-county-specialty/

# 3. Assemble the fat-jar for this module only (root build owns the graph).
RUN sbt -no-colors -batch "project gold-provider-density-by-county-specialty" clean assembly \
 && mkdir -p /out \
 && cp gold-provider-density-by-county-specialty/target/scala-2.13/gold-provider-density-by-county-specialty-*.jar /out/gold-provider-density-by-county-specialty.jar

# -----------------------------------------------------------------------------
# Stage 2: runtime
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jre-jammy

LABEL org.opencontainers.image.title="gold-provider-density-by-county-specialty"
LABEL org.opencontainers.image.vendor="HiLabs"
LABEL org.opencontainers.image.description="Silver FHIR -> gold.provider_density_by_county_specialty (Spark Structured Streaming, MoR MERGE)"
LABEL org.opencontainers.image.source="https://hilabs.atlassian.net"

# No public Spark image ships Scala 2.13 (bitnami/apache bundle scala-library
# 2.12, binary-incompatible with our 2.13 fat-jar -> NoSuchMethodError). Install
# the official Spark 3.5.1 Scala-2.13 distro instead.
ENV SPARK_HOME=/opt/spark \
    APP_HOME=/opt/lakehouse \
    PATH=/opt/spark/bin:$PATH \
    APP_NAME=gold-provider-density-by-county-specialty \
    SPARK_MASTER_URL=spark://spark-master:7077 \
    SPARK_DRIVER_MEMORY=2g \
    SPARK_EXECUTOR_MEMORY=2g \
    SPARK_EXECUTOR_CORES=2

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3-scala2.13.tgz -o /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && mv /opt/spark-3.5.1-bin-hadoop3-scala2.13 /opt/spark \
    && rm /tmp/spark.tgz

RUN mkdir -p ${APP_HOME}

COPY --from=builder /out/gold-provider-density-by-county-specialty.jar ${APP_HOME}/gold-provider-density-by-county-specialty.jar
COPY gold-provider-density-by-county-specialty/src/main/resources/application.conf ${APP_HOME}/application.conf
COPY gold-provider-density-by-county-specialty/src/main/resources/logback.xml      ${APP_HOME}/logback.xml

# Runs as root (uid 0 is in /etc/passwd, so Hadoop UGI login succeeds).
WORKDIR ${APP_HOME}

# Streaming heartbeat: the host orchestrator (docker-compose) does real liveness
# via the Spark UI; this is a cheap process check.
HEALTHCHECK --interval=30s --timeout=10s --start-period=90s --retries=3 \
    CMD pgrep -f gold-provider-density-by-county-specialty || exit 1

# spark-submit reads runtime config from env via lakehouse-common.Config; the
# audit sink reads AUDIT_* env directly. Iceberg + AWS bundle are baked into the
# fat-jar, so no --packages are needed at runtime. This service has no CLI flags
# — it always materialises gold.provider_density_by_county_specialty.
ENTRYPOINT ["/bin/bash", "-lc", "\
  exec /opt/spark/bin/spark-submit \
    --master ${SPARK_MASTER_URL} \
    --deploy-mode client \
    --name gold-provider-density-by-county-specialty \
    --class com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty.Main \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --executor-cores ${SPARK_EXECUTOR_CORES} \
    --conf spark.driver.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --conf spark.executor.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --files ${APP_HOME}/application.conf,${APP_HOME}/logback.xml \
    ${APP_HOME}/gold-provider-density-by-county-specialty.jar \
"]
