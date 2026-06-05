#!/usr/bin/env bash
# =============================================================================
#  seed-bronze.sh — populate EVERY bronze table from the public datasets.
#
#  For each dataset it:
#    1. samples the local source CSV (header + N rows; the full NPPES file is ~10GB),
#    2. stages the sample in MinIO at  s3a://landing/<key>  (via `mc pipe`),
#    3. emits an append-mode IngestEvent pointer to Kafka (ingest.events.*),
#  so the running bronze-ingestor (subscribePattern = ingest.events..*) picks it
#  up, reads the CSV from MinIO, and writes the Iceberg bronze table.
#
#  Append mode (not full_snapshot) is deliberate: it produces APPEND snapshots,
#  which the Silver streaming readers can consume (overwrite snapshots cannot be
#  streamed). dataset_id == bronze table name (see common/DatasetId.scala).
#
#  Usage:
#     ./scripts/seed-bronze.sh [SAMPLE_ROWS]      # default 2000; 0 = whole file
#     SAMPLE_ROWS=5000 ./scripts/seed-bronze.sh
#
#  Re-runnable: every call appends a fresh snapshot to each table.
# =============================================================================
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"; cd "$ROOT"
[ -f .env ] && { set -a; . ./.env; set +a; }

ROWS="${1:-${SAMPLE_ROWS:-2000}}"
KAFKA_SVC="${KAFKA_SERVICE:-kafka}"
KAFKA_INTERNAL="${KAFKA_INTERNAL_BOOTSTRAP:-kafka:29092}"
MU="${MINIO_ROOT_USER:-minio_admin}"
MP="${MINIO_ROOT_PASSWORD:-minio_admin_password_change_me}"
NET="$(docker network ls --format '{{.Name}}' | grep -i lakehouse | head -1)"

# dataset_id | local source CSV | MinIO key (under landing/) | kafka topic
DATASETS=(
  "nppes_npi_monthly|landing/nppes/npidata_pfile_20050523-20260510.csv|nppes/npidata_sample.csv|ingest.events.nppes"
  "nppes_othername|landing/nppes/othername_pfile_20050523-20260510.csv|nppes/othername_sample.csv|ingest.events.nppes"
  "nppes_endpoint|landing/nppes/endpoint_pfile_20050523-20260510.csv|nppes/endpoint_sample.csv|ingest.events.nppes"
  "nppes_practice_location|landing/nppes/pl_pfile_20050523-20260510.csv|nppes/pl_sample.csv|ingest.events.nppes"
  "dac_national_downloadable|landing/doctors_clinicians/DAC_NationalDownloadableFile.csv|dac/dac_sample.csv|ingest.events.dac"
  "open_payments_general|landing/open_payments/OP_DTL_GNRL_PGYR2024_P01232026_01102026.csv|open_payments/op_general_sample.csv|ingest.events.openpayments"
)

md5hex() { md5 -q "$1" 2>/dev/null || md5sum "$1" | awk '{print $1}'; }
stage="$ROOT/landing/_seed"; mkdir -p "$stage"; trap 'rm -rf "$stage"' EXIT

echo "==> seed-bronze: ROWS=$ROWS  network=$NET"
emitted=0; skipped=0
for row in "${DATASETS[@]}"; do
  IFS='|' read -r dsid src key topic <<< "$row"
  if [ ! -f "$src" ]; then echo "  -- skip $dsid (source not found: $src)"; skipped=$((skipped+1)); continue; fi

  sample="$stage/$(basename "$key")"
  if [ "$ROWS" -gt 0 ]; then head -n $((ROWS + 1)) "$src" > "$sample"; else cp "$src" "$sample"; fi
  n=$(( $(wc -l < "$sample") - 1 )); [ "$n" -lt 0 ] && n=0
  md5="$(md5hex "$sample")"

  # stage in MinIO (mc pipe — no host bind-mount needed, works on Docker Desktop)
  if ! cat "$sample" | docker run --rm -i --network "$NET" --entrypoint sh minio/mc:latest -lc \
        "mc alias set lake http://minio:9000 '$MU' '$MP' >/dev/null 2>&1 && mc pipe lake/landing/$key" >/dev/null 2>&1; then
    echo "  !! $dsid: MinIO upload failed"; continue
  fi

  # build + emit the append-mode pointer envelope
  msg="$(python3 - "$dsid" "$key" "$n" "$md5" <<'PY'
import json, uuid, datetime, sys
dsid, key, n, md5 = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
print(json.dumps({
  "schema_version": "1.0", "event_id": str(uuid.uuid4()), "producer_id": "seed-bronze",
  "dataset_id": dsid, "dataset_version": "2026-06-SEED",
  "s3_path": f"s3a://landing/{key}", "format": "csv",
  "primary_file_in_zip": None, "schema_hint_uri": None,
  "row_count_hint": n, "checksum_md5": md5,
  "event_ts": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
  "ingest_mode": "append",
}))
PY
)"
  if printf '%s\n' "$msg" | docker compose exec -T "$KAFKA_SVC" \
        kafka-console-producer --bootstrap-server "$KAFKA_INTERNAL" --topic "$topic" >/dev/null 2>&1; then
    echo "  ++ $dsid -> s3a://landing/$key (${n} rows) -> $topic  [append]"
    emitted=$((emitted+1))
  else
    echo "  !! $dsid: Kafka produce failed"
  fi
done

echo "==> done: $emitted emitted, $skipped skipped."
echo "    watch bronze:  docker compose logs -f bronze-ingestor"
echo "    verify (Trino): SELECT table_name, ... FROM lakehouse.information_schema.tables"
