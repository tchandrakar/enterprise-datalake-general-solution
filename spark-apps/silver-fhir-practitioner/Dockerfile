# syntax=docker/dockerfile:1.7
# =============================================================================
# silver-fhir-practitioner multi-stage Dockerfile.
#
# Stage 1: Build the fat-jar with sbt-assembly on a JDK21 + sbt builder image.
#          This module's build.sbt is self-contained and pulls lakehouse-common
#          as a sibling source project (../lakehouse-common), so the build
#          context must be the parent `spark-apps/` directory.
# Stage 2: Copy ONLY the jar onto bitnamilegacy/spark:3.5.1 and run spark-submit as
#          the non-root bitnami user (uid 1001).
#
# Build context: the parent `spark-apps/` directory. Build with:
#   docker build -f silver-fhir-practitioner/Dockerfile -t hilabs/silver-fhir-practitioner:dev .
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1 - builder
# -----------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-jammy AS builder

ARG SBT_VERSION=1.10.2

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

# This module is a sub-project of the spark-apps aggregate: the project graph,
# the dependsOn(lakehouse-common) edge, the shared deps (project/Dependencies.scala)
# and the assembly settings all live in the parent ../build.sbt. So the builder
# pulls the parent build descriptors + project/ first (layer cache), then this
# module's sources and the shared lakehouse-common library, and assembles via
# `sbt "project silver-fhir-practitioner" assembly`.

# 1. Parent build descriptors first to maximise Docker layer cache.
COPY project/                  ./project/
COPY build.sbt                 ./build.sbt
COPY .scalafmt.conf            ./.scalafmt.conf
COPY lakehouse-common/build.sbt ./lakehouse-common/build.sbt
COPY silver-fhir-practitioner/build.sbt ./silver-fhir-practitioner/build.sbt

RUN sbt -no-colors -batch update || true

# 2. Bring in the actual sources (this module + the shared library).
COPY lakehouse-common         ./lakehouse-common
COPY silver-fhir-practitioner ./silver-fhir-practitioner

# 3. Assemble the fat-jar for this module only. Give sbt a bigger heap +G1 so the
#    assembly merge of the ~400MB fat-jar doesn't thrash a 1GB heap (was ~10min).
ENV SBT_OPTS="-Xmx3g -XX:+UseG1GC -XX:ReservedCodeCacheSize=512m"
RUN sbt -no-colors -batch "project silver-fhir-practitioner" assembly

# -----------------------------------------------------------------------------
# Stage 2 - runtime
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jre-jammy

# No public Spark image ships Scala 2.13 (bitnami/apache bundle scala-library
# 2.12, binary-incompatible with our 2.13 fat-jar -> NoSuchMethodError). Install
# the official Spark 3.5.1 Scala-2.13 distro instead.
ENV SPARK_HOME=/opt/spark \
    APP_HOME=/opt/app \
    PATH=/opt/spark/bin:$PATH \
    LANG=C.UTF-8 \
    TZ=UTC

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3-scala2.13.tgz -o /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && mv /opt/spark-3.5.1-bin-hadoop3-scala2.13 /opt/spark \
    && rm /tmp/spark.tgz

RUN mkdir -p ${APP_HOME}/conf ${APP_HOME}/logs

# Copy the assembled jar in under a stable name (drop the SemVer suffix).
COPY --from=builder /workspace/silver-fhir-practitioner/target/scala-2.13/silver-fhir-practitioner-*.jar \
     ${APP_HOME}/silver-fhir-practitioner.jar

# Ship the logback override so operators can mount their own without rebuilding.
COPY silver-fhir-practitioner/src/main/resources/logback.xml ${APP_HOME}/conf/logback.xml

# Runs as root (uid 0 is in /etc/passwd, so Hadoop UGI login succeeds).
# Healthcheck: the host orchestrator does real liveness via the Spark UI; here
# we just confirm the driver process is alive.
HEALTHCHECK --interval=30s --timeout=10s --start-period=120s --retries=3 \
    CMD pgrep -f silver-fhir-practitioner || exit 1

WORKDIR ${APP_HOME}

ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--master", "local[*]", \
     "--deploy-mode", "client", \
     "--name", "silver-fhir-practitioner", \
     "--class", "com.hilabs.lakehouse.silver.Main", \
     "--conf", "spark.driver.extraJavaOptions=-Dlogback.configurationFile=/opt/app/conf/logback.xml", \
     "--packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.13:1.6.1,org.apache.iceberg:iceberg-aws-bundle:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.4", \
     "/opt/app/silver-fhir-practitioner.jar"]
