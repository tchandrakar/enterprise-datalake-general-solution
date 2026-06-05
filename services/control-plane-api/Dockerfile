# =========================================================
#  control-plane-api — multi-stage build
#  Stage 1: build the fat jar with Maven.
#  Stage 2: tiny JRE-only runtime, non-root user.
#
#  BUILD DEPENDENCY: depends on the sibling module
#  services/lakehouse-audit-java (com.hilabs:lakehouse-audit-java), which is not
#  published to a registry. With the current compose build context of
#  ./services/control-plane-api that module is not visible here, so go-offline /
#  package cannot resolve it. The monorepo build (task #18/#19) must either widen
#  the build context to ./services and, before the `COPY pom.xml` below, add:
#      COPY ../lakehouse-audit-java /workspace/lakehouse-audit-java
#      RUN mvn -B -q -f /workspace/lakehouse-audit-java/pom.xml -DskipTests install
#  or publish lakehouse-audit-java to the Nexus. Local `mvn package` works because
#  the module is installed in ~/.m2 (run `mvn -DskipTests install` in
#  services/lakehouse-audit-java first).
# =========================================================

ARG MAVEN_IMAGE=maven:3.9.9-eclipse-temurin-21
ARG JRE_IMAGE=eclipse-temurin:21-jre-jammy

# ---------- build ----------
FROM ${MAVEN_IMAGE} AS build
WORKDIR /workspace

# Cache dependencies first.
COPY pom.xml ./
RUN mvn -B -q -DskipTests dependency:go-offline

# Sources + package.
COPY src ./src
RUN mvn -B -q -DskipTests package

# ---------- runtime ----------
FROM ${JRE_IMAGE} AS runtime

# Non-root user.
RUN groupadd --system --gid 1000 lakehouse \
 && useradd  --system --uid 1000 --gid lakehouse --home /app --shell /usr/sbin/nologin lakehouse

WORKDIR /app

COPY --from=build /workspace/target/control-plane-api.jar /app/control-plane-api.jar

ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxRAMPercentage=75.0 -Djava.security.egd=file:/dev/./urandom"
ENV SPRING_PROFILES_ACTIVE=docker
ENV SERVER_PORT=8086

EXPOSE 8086

USER lakehouse:lakehouse

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/control-plane-api.jar"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=5 \
  CMD curl -fsS http://localhost:${SERVER_PORT:-8086}/actuator/health || exit 1
