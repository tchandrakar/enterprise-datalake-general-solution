#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# run-maintenance.sh - submit the maintenance-job fat jar to spark-master via
# its REST endpoint (port 6066).
#
# This script lives inside the supercronic container (see Dockerfile.cron). It
# does NOT need a local Spark install - it only POSTs a JSON payload to the
# spark-master REST API and polls until the driver finishes.
#
# Configuration (env vars):
#   SPARK_REST_URL          http://spark-master:6066 (default)
#   SPARK_MASTER_URL        spark://spark-master:7077
#   SPARK_APP_JAR           location of the fat jar; either local:///… inside
#                           the spark-master container, or s3a://… if the
#                           cluster has S3 access (POC default: local://).
#   LAKEHOUSE_EXTRA_JARS    comma-separated extra --jars (Iceberg, AWS bundle).
#   APP_NAME                Submitted app name (default: maintenance-job-cron).
#
# Arguments:
#   Forwarded verbatim to MaintenanceJobApp.main (e.g. --ops compact --tables .*)
# -----------------------------------------------------------------------------
set -euo pipefail

LOG_TAG="[run-maintenance.sh] $(date -u +%Y-%m-%dT%H:%M:%SZ)"

: "${SPARK_REST_URL:=http://spark-master:6066}"
: "${SPARK_MASTER_URL:=spark://spark-master:7077}"
: "${SPARK_APP_JAR:=local:///opt/lakehouse/jars/maintenance-job.jar}"
: "${APP_NAME:=maintenance-job-cron}"
: "${LAKEHOUSE_EXTRA_JARS:=}"
: "${SUBMIT_POLL_INTERVAL_S:=10}"
: "${SUBMIT_POLL_TIMEOUT_S:=3600}"

echo "${LOG_TAG} starting; args=$*"

if [[ "$#" -eq 0 ]]; then
  echo "${LOG_TAG} no args provided - defaulting to compact,expire,orphan over 7d" >&2
  set -- --ops compact,expire,orphan --tables ".*" --older-than 7d
fi

# Build a JSON array from the positional args. jq makes this safe against
# quoting weirdness.
APP_ARGS_JSON=$(printf '%s\n' "$@" | jq -R . | jq -s .)

# Build env-var pass-through. spark-submit REST API takes a flat sparkProperties
# map; everything else we want available at the executor JVM is pushed in as
# `spark.executorEnv.*`.
PROPS=$(jq -n \
  --arg name      "${APP_NAME}" \
  --arg master    "${SPARK_MASTER_URL}" \
  --arg jar       "${SPARK_APP_JAR}" \
  --arg extraJars "${LAKEHOUSE_EXTRA_JARS}" \
  --arg kafka     "${KAFKA_BOOTSTRAP_SERVERS:-}" \
  --arg minioEp   "${MINIO_ENDPOINT:-}" \
  --arg minioAk   "${MINIO_ACCESS_KEY:-}" \
  --arg minioSk   "${MINIO_SECRET_KEY:-}" \
  --arg jdbcUrl   "${ICEBERG_JDBC_URL:-}" \
  --arg jdbcUser  "${ICEBERG_JDBC_USER:-}" \
  --arg jdbcPass  "${ICEBERG_JDBC_PASS:-}" \
  '{
    "spark.app.name":          $name,
    "spark.master":            $master,
    "spark.submit.deployMode": "cluster",
    "spark.jars":              $extraJars,
    "spark.executorEnv.KAFKA_BOOTSTRAP_SERVERS": $kafka,
    "spark.executorEnv.MINIO_ENDPOINT":          $minioEp,
    "spark.executorEnv.MINIO_ACCESS_KEY":        $minioAk,
    "spark.executorEnv.MINIO_SECRET_KEY":        $minioSk,
    "spark.executorEnv.ICEBERG_JDBC_URL":        $jdbcUrl,
    "spark.executorEnv.ICEBERG_JDBC_USER":       $jdbcUser,
    "spark.executorEnv.ICEBERG_JDBC_PASS":       $jdbcPass
  } | with_entries(select(.value != ""))')

PAYLOAD=$(jq -n \
  --arg jar      "${SPARK_APP_JAR}" \
  --arg cls      "com.hilabs.lakehouse.maintenance.MaintenanceJobApp" \
  --argjson args "${APP_ARGS_JSON}" \
  --argjson props "${PROPS}" \
  '{
    "action": "CreateSubmissionRequest",
    "appResource": $jar,
    "clientSparkVersion": "3.5.1",
    "mainClass": $cls,
    "appArgs": $args,
    "sparkProperties": $props,
    "environmentVariables": { "SPARK_ENV_LOADED": "1" }
  }')

echo "${LOG_TAG} POST ${SPARK_REST_URL}/v1/submissions/create"
SUBMIT_RESP=$(curl -fsS -H 'Content-Type: application/json' \
                  -X POST "${SPARK_REST_URL}/v1/submissions/create" \
                  -d "${PAYLOAD}")

SUBMISSION_ID=$(echo "${SUBMIT_RESP}" | jq -r '.submissionId')
SUCCESS=$(echo "${SUBMIT_RESP}" | jq -r '.success')

if [[ "${SUCCESS}" != "true" || -z "${SUBMISSION_ID}" || "${SUBMISSION_ID}" == "null" ]]; then
  echo "${LOG_TAG} ERROR: submission failed: ${SUBMIT_RESP}" >&2
  exit 1
fi

echo "${LOG_TAG} submitted; id=${SUBMISSION_ID}"

# Poll until the driver reaches a terminal state.
elapsed=0
while true; do
  if (( elapsed >= SUBMIT_POLL_TIMEOUT_S )); then
    echo "${LOG_TAG} timeout after ${SUBMIT_POLL_TIMEOUT_S}s; submission=${SUBMISSION_ID}" >&2
    exit 124
  fi

  STATUS_JSON=$(curl -fsS "${SPARK_REST_URL}/v1/submissions/status/${SUBMISSION_ID}" || true)
  DRIVER_STATE=$(echo "${STATUS_JSON}" | jq -r '.driverState // "UNKNOWN"')

  case "${DRIVER_STATE}" in
    FINISHED)
      echo "${LOG_TAG} driver FINISHED; id=${SUBMISSION_ID}"
      exit 0
      ;;
    FAILED|ERROR|KILLED|LOST)
      echo "${LOG_TAG} driver ${DRIVER_STATE}; id=${SUBMISSION_ID} payload=${STATUS_JSON}" >&2
      exit 1
      ;;
    *)
      echo "${LOG_TAG} driver state=${DRIVER_STATE} (waiting…)"
      ;;
  esac

  sleep "${SUBMIT_POLL_INTERVAL_S}"
  elapsed=$(( elapsed + SUBMIT_POLL_INTERVAL_S ))
done
