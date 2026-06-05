#!/usr/bin/env bash
# =========================================================
#  kafka-init — create the three locked ingest topics.
#  POC: replication-factor 1 (single broker), partitions 3.
#  Idempotent: re-running is a no-op.
# =========================================================
set -euo pipefail

: "${KAFKA_BOOTSTRAP_INTERNAL:=kafka:29092}"
: "${KAFKA_TOPIC_NPPES:=ingest.events.nppes}"
: "${KAFKA_TOPIC_DAC:=ingest.events.dac}"
: "${KAFKA_TOPIC_OPENPAYMENTS:=ingest.events.openpayments}"
: "${KAFKA_TOPIC_PARTITIONS:=3}"
: "${KAFKA_TOPIC_REPLICATION_FACTOR:=1}"

log() { printf '[kafka-init] %s\n' "$*"; }

log "waiting for broker at ${KAFKA_BOOTSTRAP_INTERNAL} ..."
i=0
until kafka-broker-api-versions --bootstrap-server "${KAFKA_BOOTSTRAP_INTERNAL}" >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -ge 60 ]; then
    log "ERROR: Kafka broker never became ready"
    exit 1
  fi
  sleep 2
done
log "broker is up."

create_topic() {
  local name="$1"
  if kafka-topics --bootstrap-server "${KAFKA_BOOTSTRAP_INTERNAL}" --list 2>/dev/null \
      | grep -Fxq "${name}"; then
    log "topic '${name}' already exists — skipping"
    return 0
  fi
  log "creating topic '${name}' (partitions=${KAFKA_TOPIC_PARTITIONS}, RF=${KAFKA_TOPIC_REPLICATION_FACTOR})"
  kafka-topics \
    --bootstrap-server "${KAFKA_BOOTSTRAP_INTERNAL}" \
    --create \
    --topic "${name}" \
    --partitions "${KAFKA_TOPIC_PARTITIONS}" \
    --replication-factor "${KAFKA_TOPIC_REPLICATION_FACTOR}" \
    --config retention.ms=604800000 \
    --config cleanup.policy=delete \
    --config compression.type=producer \
    --config max.message.bytes=10485760
}

create_topic "${KAFKA_TOPIC_NPPES}"
create_topic "${KAFKA_TOPIC_DAC}"
create_topic "${KAFKA_TOPIC_OPENPAYMENTS}"

log "final topic list:"
kafka-topics --bootstrap-server "${KAFKA_BOOTSTRAP_INTERNAL}" --list

log "init complete."
