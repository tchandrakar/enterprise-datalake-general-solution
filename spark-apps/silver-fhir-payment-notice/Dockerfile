# syntax=docker/dockerfile:1.7
# =============================================================================
# silver-fhir-payment-notice multi-stage Dockerfile.
#
# Stage 1 (builder): JDK 21 + sbt. Compiles lakehouse-common from source and
#   assembles the silver-fhir-payment-notice fat-jar with sbt-assembly.
# Stage 2 (runtime): bitnamilegacy/spark:3.5.1 (matches docker-compose spark-master /
#   worker), runs as the unprivileged `spark` user (uid 1001) and invokes
#   spark-submit against com.hilabs.lakehouse.silver.SilverFhirPaymentNotice.Main.
#
# Build context expected: the parent ./spark-apps directory, so the build can
# see the shared project/, lakehouse-common/, and this module. Build with:
#   docker build -f silver-fhir-payment-notice/Dockerfile \
#                -t hilabs/silver-fhir-payment-notice:dev ./spark-apps
#
# Runtime config flows in via env (see lakehouse-common Config + Spark + the
# AuditConfig env vars):
#   KAFKA_BOOTSTRAP_SERVERS, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
#   ICEBERG_JDBC_URL, ICEBERG_JDBC_USER, ICEBERG_JDBC_PASS,
#   AUDIT_JDBC_URL, AUDIT_JDBC_USER, AUDIT_JDBC_PASSWORD,
#   STREAM_FROM_TS, SILVER_MAX_FILES
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1 - builder
# -----------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-jammy AS builder

ARG SBT_VERSION=1.10.2
ENV SBT_OPTS="-Xms512m -Xmx2g -XX:+UseG1GC"

# Install sbt by downloading the launcher directly - keeps the layer small.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
         curl ca-certificates bash gzip tar git \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL -o /tmp/sbt.tgz \
         "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
    && tar -xzf /tmp/sbt.tgz -C /opt \
    && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
    && rm /tmp/sbt.tgz

WORKDIR /workspace

# 1. Parent build descriptors first (maximise Docker layer cache on dependency
#    resolution). This module is a sub-project of the spark-apps aggregate; the
#    project graph, the dependsOn(lakehouse-common) edge, the shared deps
#    (project/Dependencies.scala) and the assembly settings all live in the
#    parent ../build.sbt. The fat-jar is built via `sbt "project silver-fhir-payment-notice" assembly`.
COPY project/                  project/
COPY build.sbt                 build.sbt
COPY .scalafmt.conf            .scalafmt.conf
COPY lakehouse-common/build.sbt  lakehouse-common/build.sbt
COPY silver-fhir-payment-notice/build.sbt  silver-fhir-payment-notice/build.sbt

RUN sbt -no-colors -batch update || true

# 2. Sources: the shared library + this module.
COPY lakehouse-common/  lakehouse-common/
COPY silver-fhir-payment-notice/  silver-fhir-payment-notice/

# 3. Assemble the fat-jar for this module only (root build owns the graph).
RUN sbt -no-colors -batch "project silver-fhir-payment-notice" clean assembly \
 && mkdir -p /out \
 && cp silver-fhir-payment-notice/target/scala-2.13/silver-fhir-payment-notice-*.jar /out/silver-fhir-payment-notice.jar

# -----------------------------------------------------------------------------
# Stage 2 - runtime
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jre-jammy

LABEL org.opencontainers.image.title="silver-fhir-payment-notice"
LABEL org.opencontainers.image.vendor="HiLabs"
LABEL org.opencontainers.image.description="Bronze Open Payments -> FHIR PaymentNotice (SunshineActPayment) MoR silver transformer"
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
    APP_NAME=silver-fhir-payment-notice \
    LANG=C.UTF-8 \
    TZ=UTC

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3-scala2.13.tgz -o /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && mv /opt/spark-3.5.1-bin-hadoop3-scala2.13 /opt/spark \
    && rm /tmp/spark.tgz

RUN mkdir -p ${APP_HOME}

COPY --from=builder /out/silver-fhir-payment-notice.jar ${APP_HOME}/silver-fhir-payment-notice.jar
COPY silver-fhir-payment-notice/src/main/resources/application.conf ${APP_HOME}/application.conf
COPY silver-fhir-payment-notice/src/main/resources/logback.xml      ${APP_HOME}/logback.xml

# Runs as root (uid 0 is in /etc/passwd, so Hadoop UGI login succeeds).
WORKDIR ${APP_HOME}

# Liveness: the streaming app prints a per-batch heartbeat; the host
# orchestrator does the real check via the Spark UI.
HEALTHCHECK --interval=30s --timeout=10s --start-period=90s --retries=3 \
    CMD pgrep -f silver-fhir-payment-notice || exit 1

ENTRYPOINT ["/bin/bash", "-lc", "\
  exec /opt/spark/bin/spark-submit \
    --master ${SPARK_MASTER_URL} \
    --deploy-mode client \
    --name silver-fhir-payment-notice \
    --class com.hilabs.lakehouse.silver.SilverFhirPaymentNotice.Main \
    --driver-memory ${SPARK_DRIVER_MEMORY} \
    --executor-memory ${SPARK_EXECUTOR_MEMORY} \
    --executor-cores ${SPARK_EXECUTOR_CORES} \
    --conf spark.driver.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --conf spark.executor.extraJavaOptions=-Dlogback.configurationFile=${APP_HOME}/logback.xml \
    --files ${APP_HOME}/application.conf,${APP_HOME}/logback.xml \
    ${APP_HOME}/silver-fhir-payment-notice.jar \
"]
