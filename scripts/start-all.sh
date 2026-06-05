#!/usr/bin/env bash
# =============================================================================
#  start-all.sh — ONE command to bring up the entire Datalake POC locally.
#
#      ./scripts/start-all.sh          (or:  make up)
#
#  Starts, in order:
#    1. Docker daemon (launches Docker Desktop if needed)
#    2. Infra            — Postgres, MinIO, Kafka, Zookeeper, Trino, Kafka-UI
#    3. Spark apps       — bronze-ingestor (+ any silver/gold images already built)
#    4. control-plane-api — host process (needs a JDK >= 21), on :28086
#    5. pipeline-status-ui — Vite dev server, on :5273
#
#  Idempotent: safe to re-run. To stop everything:  make down
# =============================================================================
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
[ -f .env ] || cp .env.example .env

# --- locate a JDK >= 21 for control-plane-api (its jar is Java 21 bytecode) ---
JAVA21="$(/usr/libexec/java_home -v 21 2>/dev/null || true)/bin/java"
[ -x "$JAVA21" ] || JAVA21="/opt/homebrew/opt/openjdk/bin/java"
[ -x "$JAVA21" ] || JAVA21="java"

echo "==> [1/5] Docker daemon"
if ! docker info >/dev/null 2>&1; then
  open -a Docker 2>/dev/null || open -a "Docker Desktop" 2>/dev/null || true
  printf "    waiting for docker"
  until docker info >/dev/null 2>&1; do sleep 3; printf "."; done; echo
fi
echo "    docker ok"

echo "==> [2/5] Infra"
docker compose up -d postgres minio minio-init zookeeper kafka kafka-init kafka-ui trino >/dev/null
for s in postgres kafka trino minio; do
  printf "    %-9s" "$s"
  until docker compose ps "$s" --format '{{.Status}}' 2>/dev/null | grep -qi healthy; do sleep 3; printf "."; done
  echo " healthy"
done

echo "==> [3/5] Spark transformers (bronze + any built silver/gold)"
docker compose up -d --no-deps bronze-ingestor >/dev/null 2>&1 || true
for svc in $(docker compose config --services 2>/dev/null | grep -E '^(silver-fhir-|gold-)'); do
  if docker image inspect "lakehouse/${svc}:dev" >/dev/null 2>&1; then
    docker compose up -d --no-deps "$svc" >/dev/null 2>&1 && echo "    + $svc"
  fi
done

echo "==> [4/5] control-plane-api (host, $("$JAVA21" -version 2>&1 | head -1))"
pkill -f "control-plane-api.jar" 2>/dev/null || true; sleep 2
JAR="$ROOT/services/control-plane-api/target/control-plane-api.jar"
[ -f "$JAR" ] || ( cd services/control-plane-api && mvn -q -DskipTests package )
nohup env \
  SERVER_PORT=28086 \
  SPARK_CATALOG_JDBC_URL=jdbc:postgresql://localhost:25432/iceberg_catalog \
  S3_ENDPOINT=http://localhost:29000 S3_REGION=us-east-1 AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 \
  TRINO_JDBC_URL=jdbc:trino://localhost:28085/lakehouse \
  SPRING_KAFKA_BOOTSTRAP_SERVERS=localhost:29092 KAFKA_BOOTSTRAP_SERVERS=localhost:29092 \
  CONTROL_PLANE_DB_URL=jdbc:postgresql://localhost:25432/control_plane \
  AUDIT_JDBC_URL=jdbc:postgresql://localhost:25432/audit_log \
  SPARK_MASTER_REST_URL=http://localhost:26066 SPARK_MASTER_WEB_UI=http://localhost:28080 \
  PRODUCER_SVC_URL=http://localhost:28090 \
  LANDING_INCOMING_DIR="$ROOT/landing/incoming" \
  "$JAVA21" -jar "$JAR" > /tmp/control-plane.log 2>&1 &
echo "    starting on :28086  (logs: /tmp/control-plane.log)"

echo "==> [5/5] pipeline-status-ui (Vite dev on :5273)"
( cd services/pipeline-status-ui
  [ -d node_modules ] || npm install --no-audit --no-fund >/dev/null 2>&1
  nohup npm run dev > /tmp/ui-dev.log 2>&1 & )
echo "    starting on :5273  (logs: /tmp/ui-dev.log)"

cat <<EOF

================================================================
  Datalake POC (Material-UI fork) is starting (control-plane + UI ready in ~20s).
    UI             ->  http://localhost:5273
    Control-plane  ->  http://localhost:28086/api/v1/pipeline/topology
    Kafka UI       ->  http://localhost:28089
    Trino          ->  http://localhost:28085
    MinIO console  ->  http://localhost:29001   (minio_admin / minio_admin_password_change_me)
  Stop everything:   make down
================================================================
EOF
