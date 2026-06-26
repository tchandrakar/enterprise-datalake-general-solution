# syntax=docker/dockerfile:1.7
#
# producer-svc — Play 3.0 (Scala 3) image.
#
# BUILD CONTEXT: this service is part of the sbt multi-project build at `services/`
# (it depends on the sibling `lakehouse-audit` module via `dependsOn`). The image is
# therefore built from the `services/` directory as the docker build context, NOT from
# `services/producer-svc/`. docker-compose should set:
#     build:
#       context: ./services
#       dockerfile: producer-svc/Dockerfile
#
# ---------- build (sbt dist) ----------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

# Install sbt.
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl gnupg \
 && curl -sL "https://github.com/sbt/sbt/releases/download/v1.10.7/sbt-1.10.7.tgz" | tar -xz -C /opt \
 && ln -s /opt/sbt/bin/sbt /usr/local/bin/sbt \
 && rm -rf /var/lib/apt/lists/*

# Cache build definition + plugins first for layer reuse.
COPY build.sbt ./
COPY project ./project
RUN sbt update

# Copy the modules this service needs and stage the runnable dist.
COPY lakehouse-audit ./lakehouse-audit
COPY producer-svc ./producer-svc
RUN sbt "producerSvc/stage"

# ---------- runtime ----------
FROM eclipse-temurin:21-jre AS runtime

# Non-root user.
RUN groupadd --system --gid 1001 hilabs \
 && useradd  --system --uid 1001 --gid 1001 --home /app --shell /sbin/nologin hilabs

WORKDIR /app
COPY --from=build /workspace/producer-svc/target/universal/stage /app

# Watcher root must exist & be writable so the bind-mount can land there.
RUN mkdir -p /landing/incoming /landing/incoming/_processed /landing/incoming/_failed \
 && chown -R hilabs:hilabs /app /landing

USER hilabs
EXPOSE 8090

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+UseG1GC -Djava.security.egd=file:/dev/./urandom"
# Provide a stable application secret in real deployments via APPLICATION_SECRET.
ENV APPLICATION_SECRET="changeme-producer-svc-dev-secret-changeme-0123456789"

# The Play start script lives under bin/<project-name>.
ENTRYPOINT ["sh","-c","exec /app/bin/producer-svc -Dhttp.port=8090 $JAVA_OPTS"]
