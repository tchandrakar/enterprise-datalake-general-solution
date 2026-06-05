#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# submit.sh - wraps spark-submit for the maintenance-job fat jar.
#
# Called by:
#   * `docker run` of the maintenance-job image (one-shot manual maintenance)
#   * the supercronic container (Dockerfile.cron) on the configured schedule
#
# Reads:
#   SPARK_MASTER_URL          spark://host:7077          (client mode)
#   SPARK_REST_URL            http://host:6066           (cluster mode fallback)
#   SPARK_SUBMIT_DEPLOY_MODE  client | cluster (default: client)
#   LAKEHOUSE_JAR             absolute path to maintenance-job.jar
#   LAKEHOUSE_EXTRA_JARS      comma-separated --jars list (Iceberg etc.)
#
# All positional args are forwarded to the Spark application (Main).
# -----------------------------------------------------------------------------
set -euo pipefail

: "${SPARK_MASTER_URL:?SPARK_MASTER_URL is required}"
: "${LAKEHOUSE_JAR:?LAKEHOUSE_JAR is required}"

deploy_mode="${SPARK_SUBMIT_DEPLOY_MODE:-client}"
extra_jars="${LAKEHOUSE_EXTRA_JARS:-}"
driver_mem="${SPARK_DRIVER_MEMORY:-1g}"
executor_mem="${SPARK_EXECUTOR_MEMORY:-1g}"
executor_cores="${SPARK_EXECUTOR_CORES:-1}"
app_args=("$@")

echo "[submit.sh] master=${SPARK_MASTER_URL} mode=${deploy_mode} jar=${LAKEHOUSE_JAR}"
echo "[submit.sh] app args: ${app_args[*]}"

submit_args=(
  --master "${SPARK_MASTER_URL}"
  --deploy-mode "${deploy_mode}"
  --class com.hilabs.lakehouse.maintenance.MaintenanceJobApp
  --name "maintenance-job"
  --driver-memory "${driver_mem}"
  --executor-memory "${executor_mem}"
  --executor-cores "${executor_cores}"
  --conf "spark.driver.userClassPathFirst=false"
  --conf "spark.executor.userClassPathFirst=false"
)

if [[ -n "${extra_jars}" ]]; then
  submit_args+=(--jars "${extra_jars}")
fi

# Env-driven config keys for the embedded Config loader. The fat jar already
# ships application.conf; these envs override at runtime without rebuilding.
for k in KAFKA_BOOTSTRAP_SERVERS MINIO_ENDPOINT MINIO_ACCESS_KEY MINIO_SECRET_KEY \
         ICEBERG_JDBC_URL ICEBERG_JDBC_USER ICEBERG_JDBC_PASS APP_NAME; do
  if [[ -n "${!k:-}" ]]; then
    submit_args+=(--conf "spark.executorEnv.${k}=${!k}")
    submit_args+=(--conf "spark.yarn.appMasterEnv.${k}=${!k}")
  fi
done

exec spark-submit "${submit_args[@]}" "${LAKEHOUSE_JAR}" "${app_args[@]}"
