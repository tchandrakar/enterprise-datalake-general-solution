# =============================================================================
# maintenance-job - Spark fat-jar runner image
#
# Multi-stage:
#   1) build  - sbt assembly produces the fat jar
#   2) runtime - bitnami/spark base, copies jar + entrypoint
#
# The image is meant to be invoked one-shot (the cron container `docker exec`s
# spark-submit, but for local POC runs you can also `docker run` this image
# directly and it will spark-submit against the local cluster). See
# Dockerfile.cron for the scheduler that drives this.
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1 - build
# -----------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-jammy AS build

ARG SBT_VERSION=1.10.1
ENV SBT_HOME=/opt/sbt
ENV PATH=$SBT_HOME/bin:$PATH

# Install sbt
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates gnupg \
 && curl -sL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" \
      | tar -xz -C /opt \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# Copy the *whole* spark-apps tree because maintenance-job depends on
# lakehouse-common via sbt project aggregation.
COPY spark-apps/ /workspace/spark-apps/

WORKDIR /workspace/spark-apps
RUN sbt "project maintenance-job" clean assembly

# -----------------------------------------------------------------------------
# Stage 2 - runtime
# -----------------------------------------------------------------------------
FROM bitnamilegacy/spark:3.5.1

USER root

# Iceberg + AWS bundles are NOT in bitnami/spark by default; ship them
# alongside the fat-jar so spark-submit can --jars include them. The
# lakehouse-common build pulls these in transitively too, but we still
# include them here for the standalone path.
ARG ICEBERG_VERSION=1.5.2
ARG AWS_BUNDLE_VERSION=1.5.2

RUN mkdir -p /opt/lakehouse/jars /opt/lakehouse/bin \
 && curl -fsSL -o /opt/lakehouse/jars/iceberg-spark-runtime-3.5_2.13-${ICEBERG_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.13-${ICEBERG_VERSION}.jar" \
 && curl -fsSL -o /opt/lakehouse/jars/iceberg-aws-bundle-${AWS_BUNDLE_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${AWS_BUNDLE_VERSION}/iceberg-aws-bundle-${AWS_BUNDLE_VERSION}.jar"

COPY --from=build /workspace/spark-apps/maintenance-job/target/scala-2.13/maintenance-job-*.jar \
                  /opt/lakehouse/jars/maintenance-job.jar

COPY spark-apps/maintenance-job/docker/submit.sh /opt/lakehouse/bin/submit.sh
RUN chmod +x /opt/lakehouse/bin/submit.sh

# Non-root for runtime - bitnami/spark image already ships a `spark` user.
RUN chown -R 1001:0 /opt/lakehouse
USER 1001

ENV SPARK_MASTER_URL="spark://spark-master:7077" \
    SPARK_REST_URL="http://spark-master:6066" \
    SPARK_SUBMIT_DEPLOY_MODE="client" \
    LAKEHOUSE_JAR=/opt/lakehouse/jars/maintenance-job.jar \
    LAKEHOUSE_EXTRA_JARS="/opt/lakehouse/jars/iceberg-spark-runtime-3.5_2.13-${ICEBERG_VERSION}.jar,/opt/lakehouse/jars/iceberg-aws-bundle-${AWS_BUNDLE_VERSION}.jar"

ENTRYPOINT ["/opt/lakehouse/bin/submit.sh"]
CMD ["--ops", "compact,expire,orphan", "--tables", ".*", "--older-than", "7d"]
