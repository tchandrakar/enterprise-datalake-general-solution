# syntax=docker/dockerfile:1.7
#
# BUILD DEPENDENCY: this service depends on the sibling module
# `services/lakehouse-audit-java` (com.hilabs:lakehouse-audit-java), which is not
# published to a registry. With the current docker-compose build context of
# `./services/producer-svc`, that module is NOT visible inside this build, so
# `mvn dependency:go-offline` / `package` will fail to resolve it.
#
# To build the image, the monorepo build (task #18/#19) must either:
#   (a) widen the compose build context to `./services` and add, before the
#       `COPY pom.xml` line below:
#           COPY ../lakehouse-audit-java /workspace/lakehouse-audit-java
#           RUN mvn -B -ntp -q -f /workspace/lakehouse-audit-java/pom.xml -DskipTests install
#       then build this service against the populated local repo; or
#   (b) publish lakehouse-audit-java to the Nexus and let go-offline fetch it.
# Local `mvn package` already works because the module is installed in ~/.m2
# (run `mvn -DskipTests install` in services/lakehouse-audit-java first).
#
# ---------- build ----------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

# Maven wrapper-less build: install Maven into the build image.
RUN apt-get update \
 && apt-get install -y --no-install-recommends maven \
 && rm -rf /var/lib/apt/lists/*

# Cache deps
COPY pom.xml .
RUN mvn -B -ntp -q dependency:go-offline

COPY src ./src
RUN mvn -B -ntp -q -DskipTests package \
 && cp target/producer-svc.jar /workspace/app.jar

# ---------- runtime ----------
FROM eclipse-temurin:21-jre AS runtime

# Non-root user
RUN groupadd --system --gid 1001 hilabs \
 && useradd  --system --uid 1001 --gid 1001 --home /app --shell /sbin/nologin hilabs

WORKDIR /app
COPY --from=build /workspace/app.jar /app/app.jar

# Watcher root must exist & be writable so the bind-mount can land there.
RUN mkdir -p /landing/incoming /landing/incoming/_processed /landing/incoming/_failed \
 && chown -R hilabs:hilabs /app /landing

USER hilabs
EXPOSE 8080

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+UseG1GC -Djava.security.egd=file:/dev/./urandom"
ENV SPRING_PROFILES_ACTIVE=docker

ENTRYPOINT ["sh","-c","exec java $JAVA_OPTS -jar /app/app.jar"]
