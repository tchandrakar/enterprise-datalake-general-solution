# =========================================================
#  control-plane-api — Play 3.0 (Scala 3) image, multi-stage sbt build.
#
#  Replaces the previous Maven/Spring-Boot image. The service is part of the
#  sbt multi-project build at `services/` and depends on the sibling
#  `lakehouse-audit` module via `dependsOn`, so the docker BUILD CONTEXT must be
#  `services/` (not `services/control-plane-api/`). docker-compose sets:
#      build:
#        context: ./services
#        dockerfile: control-plane-api/Dockerfile
#
#  Stage 1 (build): sbt + JDK 21, runs `controlPlaneApi/stage` which the Play
#  sbt-native-packager turns into a self-contained app under
#  control-plane-api/target/universal/stage (bin/<app> + lib/).
#  Stage 2 (runtime): JRE-only, non-root, copies the staged app.
# =========================================================

ARG SBT_IMAGE=sbtscala/scala-sbt:eclipse-temurin-21.0.5_11_1.10.7_3.3.4
ARG JRE_IMAGE=eclipse-temurin:21-jre

# ---------- build (sbt stage) ----------
FROM ${SBT_IMAGE} AS build
WORKDIR /workspace

# 1) Warm the dependency cache first: copy only the build definition + plugins
#    so this layer (and the downloaded jars) is reused while sources churn.
COPY build.sbt ./
COPY project ./project
RUN sbt -batch update

# 2) Copy the modules this service needs (the shared lib + the service itself)
#    and stage the runnable app.
COPY lakehouse-audit ./lakehouse-audit
COPY control-plane-api ./control-plane-api
RUN sbt -batch "controlPlaneApi/stage"

# ---------- runtime ----------
FROM ${JRE_IMAGE} AS runtime

# Non-root user.
RUN groupadd --system --gid 1000 lakehouse \
 && useradd  --system --uid 1000 --gid lakehouse --home /app --shell /usr/sbin/nologin lakehouse

WORKDIR /app
# The sbt-native-packager stage output: bin/control-plane-api + lib/*.jar.
COPY --from=build /workspace/control-plane-api/target/universal/stage /app

RUN chown -R lakehouse:lakehouse /app

ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxRAMPercentage=75.0 -Djava.security.egd=file:/dev/./urandom"
# Historical port (was server.port=8086). docker-compose also passes SERVER_PORT.
ENV SERVER_PORT=8086
# Play requires a stable application secret in prod; override via APPLICATION_SECRET.
# (application.conf reads play.http.secret.key from PLAY_HTTP_SECRET_KEY.)
ENV APPLICATION_SECRET="changeme-control-plane-api-dev-secret-changeme-0123456789"

EXPOSE 8086

USER lakehouse:lakehouse

# -Dconfig.resource=application.docker.conf selects the in-cluster overrides
#   (the Scala equivalent of the old SPRING_PROFILES_ACTIVE=docker profile).
# The Play start script lives at bin/<project-name> (lowercased name = control-plane-api).
ENTRYPOINT ["sh","-c","exec /app/bin/control-plane-api \
  -Dconfig.resource=application.docker.conf \
  -Dplay.http.secret.key=\"${APPLICATION_SECRET}\" \
  -Dhttp.port=\"${SERVER_PORT:-8086}\" \
  $JAVA_OPTS"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=5 \
  CMD curl -fsS http://localhost:${SERVER_PORT:-8086}/actuator/health || exit 1
