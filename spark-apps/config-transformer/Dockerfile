# syntax=docker/dockerfile:1.7
# =============================================================================
# config-transformer multi-stage Dockerfile.
#
# Stage 1: Build the fat-jar with sbt-assembly on a JDK21 + sbt builder image.
#          This module is a sub-project of the spark-apps aggregate and pulls
#          lakehouse-common as a sibling source project, so the build context
#          must be the parent `spark-apps/` directory.
# Stage 2: Copy ONLY the jar onto an official Spark 3.5.1 (Scala 2.13) runtime
#          and run spark-submit.
#
# Build context: the parent `spark-apps/` directory. Build with:
#   docker build -f config-transformer/Dockerfile -t lakehouse/config-transformer:dev .
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1 - builder
# -----------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-jammy AS builder

ARG SBT_VERSION=1.10.2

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

# 1. Parent build descriptors first to maximise Docker layer cache.
COPY project/                  ./project/
COPY build.sbt                 ./build.sbt
COPY .scalafmt.conf            ./.scalafmt.conf
COPY lakehouse-common/build.sbt ./lakehouse-common/build.sbt
COPY config-transformer/build.sbt ./config-transformer/build.sbt

RUN sbt -no-colors -batch update || true

# 2. Bring in the actual sources (this module + the shared library).
COPY lakehouse-common    ./lakehouse-common
COPY config-transformer  ./config-transformer

# 3. Assemble the fat-jar for this module only.
ENV SBT_OPTS="-Xmx3g -XX:+UseG1GC -XX:ReservedCodeCacheSize=512m"
RUN sbt -no-colors -batch "project config-transformer" assembly

# -----------------------------------------------------------------------------
# Stage 2 - runtime
# -----------------------------------------------------------------------------
FROM eclipse-temurin:17-jre-jammy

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
COPY --from=builder /workspace/config-transformer/target/scala-2.13/config-transformer-*.jar \
     ${APP_HOME}/config-transformer.jar

# Ship the logback override so operators can mount their own without rebuilding.
COPY config-transformer/src/main/resources/logback.xml ${APP_HOME}/conf/logback.xml

HEALTHCHECK --interval=30s --timeout=10s --start-period=120s --retries=3 \
    CMD pgrep -f config-transformer || exit 1

WORKDIR ${APP_HOME}

ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--master", "local[*]", \
     "--deploy-mode", "client", \
     "--name", "config-transformer", \
     "--class", "com.hilabs.lakehouse.transform.Main", \
     "--conf", "spark.driver.extraJavaOptions=-Dlogback.configurationFile=/opt/app/conf/logback.xml", \
     "--packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.13:1.6.1,org.apache.iceberg:iceberg-aws-bundle:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.4", \
     "/opt/app/config-transformer.jar"]
