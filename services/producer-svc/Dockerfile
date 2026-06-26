# =========================================================
#  producer-svc — Play 3.0 (Scala 3) image, multi-stage sbt build.
#
#  The service is part of the sbt multi-project build at `services/` and depends
#  on the sibling `lakehouse-audit` module via `dependsOn`, so the docker BUILD
#  CONTEXT must be `services/` (not `services/producer-svc/`). docker-compose:
#      build:
#        context: ./services
#        dockerfile: producer-svc/Dockerfile
#
#  Stage 1 (build): sbt + JDK 21, runs `producerSvc/stage` which the Play
#  sbt-native-packager turns into a self-contained app under
#  producer-svc/target/universal/stage (bin/<app> + lib/).
#  Stage 2 (runtime): JRE-only, non-root, copies the staged app.
#
#  producer-svc has no application.docker.conf — its application.conf is fully
#  ${?ENV}-driven, so no -Dconfig.resource is passed (matching the source).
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
COPY producer-svc ./producer-svc
RUN sbt -batch "producerSvc/stage"

# ---------- runtime ----------
FROM ${JRE_IMAGE} AS runtime

# Non-root user.
RUN groupadd --system --gid 1001 hilabs \
 && useradd  --system --uid 1001 --gid 1001 --home /app --shell /sbin/nologin hilabs

WORKDIR /app
# The sbt-native-packager stage output: bin/producer-svc + lib/*.jar.
COPY --from=build /workspace/producer-svc/target/universal/stage /app

# Watcher roots must exist & be writable so the bind-mount can land there.
RUN mkdir -p /landing/incoming /landing/incoming/_processed /landing/incoming/_failed \
 && chown -R hilabs:hilabs /app /landing

ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxRAMPercentage=75.0 -Djava.security.egd=file:/dev/./urandom"
# Historical port (was server.port=8090). docker-compose also passes SERVER_PORT/HTTP_PORT.
ENV HTTP_PORT=8090
# Play requires a stable application secret in prod; override via APPLICATION_SECRET.
# (application.conf reads play.http.secret.key from APPLICATION_SECRET / PLAY_SECRET.)
ENV APPLICATION_SECRET="changeme-producer-svc-dev-secret-changeme-0123456789"

USER hilabs:hilabs
EXPOSE 8090

# The Play start script lives at bin/<project-name> (lowercased name = producer-svc).
ENTRYPOINT ["sh","-c","exec /app/bin/producer-svc \
  -Dplay.http.secret.key=\"${APPLICATION_SECRET}\" \
  -Dhttp.port=\"${HTTP_PORT:-8090}\" \
  $JAVA_OPTS"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=5 \
  CMD curl -fsS http://localhost:${HTTP_PORT:-8090}/actuator/health || exit 1
