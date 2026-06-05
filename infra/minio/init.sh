#!/usr/bin/env sh
# =========================================================
#  minio-init — create POC buckets and lock them down.
#  Runs once at compose-up and exits 0.
# =========================================================
set -eu

: "${MINIO_ROOT_USER:?MINIO_ROOT_USER must be set}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD must be set}"
: "${MINIO_BUCKET_LANDING:=landing}"
: "${MINIO_BUCKET_WAREHOUSE:=warehouse}"
: "${MINIO_ENDPOINT:=http://minio:9000}"

ALIAS=lake

log() { printf '[minio-init] %s\n' "$*"; }

log "waiting for MinIO at ${MINIO_ENDPOINT} ..."
# Retry for up to 60 s; mc itself talks over HTTP, so a curl probe is not required.
i=0
until mc alias set "$ALIAS" "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -ge 30 ]; then
    log "ERROR: MinIO never became ready at ${MINIO_ENDPOINT}"
    exit 1
  fi
  sleep 2
done
log "connected as alias '$ALIAS'"

create_bucket() {
  bucket="$1"
  if mc ls "$ALIAS/$bucket" >/dev/null 2>&1; then
    log "bucket '$bucket' already exists — skipping create"
  else
    log "creating bucket '$bucket' ..."
    mc mb --ignore-existing "$ALIAS/$bucket"
  fi
  # POC: keep private. No anonymous access; clients must auth.
  mc anonymous set none "$ALIAS/$bucket" >/dev/null
  # Turn versioning ON for warehouse (Iceberg snapshots benefit) and OFF for landing.
  if [ "$bucket" = "$MINIO_BUCKET_WAREHOUSE" ]; then
    mc version enable "$ALIAS/$bucket" >/dev/null || true
  else
    mc version suspend "$ALIAS/$bucket" >/dev/null 2>&1 || true
  fi
  log "bucket '$bucket' ready (policy=none)"
}

create_bucket "$MINIO_BUCKET_LANDING"
create_bucket "$MINIO_BUCKET_WAREHOUSE"

# Pre-create the conventional prefixes producer-svc will write under.
# MinIO does not actually need empty prefixes, but a marker object makes
# the layout visible in the console.
for p in incoming _processed _failed raw; do
  mc cp /etc/hostname "$ALIAS/$MINIO_BUCKET_LANDING/.init/${p}.keep" >/dev/null 2>&1 || true
done

log "init complete."
