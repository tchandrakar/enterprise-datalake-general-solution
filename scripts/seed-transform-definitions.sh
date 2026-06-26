#!/usr/bin/env bash
# =============================================================================
# seed-transform-definitions.sh
# -----------------------------------------------------------------------------
# Idempotently provisions the no-code transform layer so that EVERY transformer
# present has a populated target (the mandatory POC rule):
#
#   1. Seeds POC bronze rows for open_payments_ownership / research (the two
#      datasets missing from the 6-file sample corpus) — only when empty — so
#      their silver `_std` transforms can populate.
#   2. Upserts every transform definition in infra/seed/transform-definitions.json
#      into the control-plane (PUT is an upsert). The config-transformer engine
#      then materialises each target within one poll interval (~30s).
#
# Safe to re-run: PUTs are upserts; the bronze seed is guarded on emptiness.
#
# Env overrides (defaults target THIS stack — datalake-poc-material-ui):
#   CONTROL_PLANE_URL   default http://localhost:28086
#   TRINO_CONTAINER     default trino-mui      (use 'trino' for datalake-poc)
#   TRINO_SERVER        default http://localhost:8085
# =============================================================================
set -euo pipefail

CONTROL_PLANE_URL="${CONTROL_PLANE_URL:-http://localhost:28086}"
TRINO_CONTAINER="${TRINO_CONTAINER:-trino-mui}"
TRINO_SERVER="${TRINO_SERVER:-http://localhost:8085}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEFS_JSON="$ROOT/infra/seed/transform-definitions.json"
SEED_SQL="$ROOT/infra/seed/openpayments-ownership-research.sql"

trino() { docker exec -i "$TRINO_CONTAINER" trino --server "$TRINO_SERVER" "$@" </dev/null 2>&1 | grep -ivE 'jline|terminal'; }

echo "==> [1/2] bronze POC seed for open_payments ownership/research (if empty)"
for tb in open_payments_ownership open_payments_research; do
  cnt=$(trino --catalog lakehouse --execute "SELECT count(*) FROM bronze.$tb" | tr -d '"[:space:]')
  if [ "${cnt:-0}" = "0" ]; then
    echo "    bronze.$tb is empty -> seeding 2000 rows"
  else
    echo "    bronze.$tb already has $cnt rows -> skip"
  fi
done
# Only run the SQL when BOTH are empty (cheap, deterministic). Comment the guard
# out to force a re-seed.
own=$(trino --catalog lakehouse --execute "SELECT count(*) FROM bronze.open_payments_ownership" | tr -d '"[:space:]')
res=$(trino --catalog lakehouse --execute "SELECT count(*) FROM bronze.open_payments_research" | tr -d '"[:space:]')
if [ "${own:-0}" = "0" ] && [ "${res:-0}" = "0" ]; then
  docker exec -i "$TRINO_CONTAINER" trino --server "$TRINO_SERVER" -f - < "$SEED_SQL" >/dev/null 2>&1 \
    && echo "    seeded bronze ownership + research"
fi

echo "==> [2/2] upserting transform definitions from $DEFS_JSON"
python3 - "$DEFS_JSON" "$CONTROL_PLANE_URL" <<'PY'
import json, sys, urllib.request
defs = json.load(open(sys.argv[1]))
base = sys.argv[2].rstrip("/")
ok = 0
for d in defs:
    body = json.dumps(d).encode()
    req = urllib.request.Request(
        f"{base}/api/v1/transform-definitions/{d['id']}",
        data=body, method="PUT",
        headers={"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=30)
        ok += 1
        print(f"    PUT {d['id']:42} -> {d['targetTable']}")
    except Exception as e:
        print(f"    FAIL {d['id']}: {e}")
print(f"==> {ok}/{len(defs)} transform definitions upserted")
PY

echo "==> done. The config-transformer engine materialises targets within ~1 poll interval."
