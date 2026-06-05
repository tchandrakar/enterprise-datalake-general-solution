# syntax=docker/dockerfile:1.7
# =============================================================================
# bronze-ingestor multi-stage Dockerfile.
#
# Stage 1: Build the fat-jar with sbt-assembly on a JDK21 + sbt builder image.
# Stage 2: Copy ONLY the jar onto bitnamilegacy/spark:3.5.1 and run spark-submit.
#
# Build context: the parent `spark-apps/` directory. Build with:
#   docker build -f bronze-ingestor/Dockerfile -t hilabs/bronze-ingestor:dev .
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

# 1. Bring in project metadata first so dependency resolution is cached.
COPY build.sbt                           ./build.sbt
COPY project/build.properties            ./project/build.properties
COPY project/plugins.sbt                 ./project/plugins.sbt
COPY project/Dependencies.scala          ./project/Dependencies.scala
# The parent build.sbt aggregates every module, so sbt needs each module's
# build.sbt present to load the project graph. They are tiny stubs (the real
# settings live in the parent build.sbt), so copying them is cheap and keeps the
# resolver-warm layer cache-friendly.
COPY lakehouse-common/build.sbt                          ./lakehouse-common/build.sbt
COPY bronze-ingestor/build.sbt                           ./bronze-ingestor/build.sbt
COPY silver-fhir-practitioner/build.sbt                  ./silver-fhir-practitioner/build.sbt
COPY silver-fhir-organization/build.sbt                  ./silver-fhir-organization/build.sbt
COPY silver-fhir-location/build.sbt                      ./silver-fhir-location/build.sbt
COPY silver-fhir-practitioner-role/build.sbt             ./silver-fhir-practitioner-role/build.sbt
COPY silver-fhir-endpoint/build.sbt                      ./silver-fhir-endpoint/build.sbt
COPY silver-fhir-healthcare-service/build.sbt            ./silver-fhir-healthcare-service/build.sbt
COPY silver-fhir-payment-notice/build.sbt                ./silver-fhir-payment-notice/build.sbt
COPY gold-provider-360/build.sbt                         ./gold-provider-360/build.sbt
COPY gold-payment-summary-by-provider-year/build.sbt     ./gold-payment-summary-by-provider-year/build.sbt
COPY gold-provider-density-by-county-specialty/build.sbt ./gold-provider-density-by-county-specialty/build.sbt
COPY gold-payment-velocity-timeseries/build.sbt          ./gold-payment-velocity-timeseries/build.sbt
COPY gold-provider-ml-features/build.sbt                 ./gold-provider-ml-features/build.sbt
COPY maintenance-job/build.sbt                           ./maintenance-job/build.sbt

RUN sbt -no-colors -batch update || true

# 2. Bring in the actual sources.
COPY lakehouse-common ./lakehouse-common
COPY bronze-ingestor  ./bronze-ingestor

# 3. Assemble the fat-jar for bronze-ingestor only.
RUN sbt -no-colors -batch "project bronze-ingestor" "assembly"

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

COPY --from=builder /workspace/bronze-ingestor/target/scala-2.13/bronze-ingestor-*.jar \
     ${APP_HOME}/bronze-ingestor.jar
COPY bronze-ingestor/src/main/resources/logback.xml ${APP_HOME}/conf/logback.xml

# Runs as root (uid 0 is in /etc/passwd, so Hadoop UGI login succeeds).
HEALTHCHECK --interval=30s --timeout=10s --start-period=120s --retries=3 \
    CMD pgrep -f bronze-ingestor || exit 1

WORKDIR ${APP_HOME}

ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--master", "local[*]", \
     "--deploy-mode", "client", \
     "--name", "bronze-ingestor", \
     "--class", "com.hilabs.lakehouse.bronze.BronzeIngestorApp", \
     "--conf", "spark.driver.extraJavaOptions=-Dlogback.configurationFile=/opt/app/conf/logback.xml", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.1,org.apache.iceberg:iceberg-spark-runtime-3.5_2.13:1.6.1,org.apache.iceberg:iceberg-aws-bundle:1.6.1,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.4", \
     "/opt/app/bronze-ingestor.jar"]
