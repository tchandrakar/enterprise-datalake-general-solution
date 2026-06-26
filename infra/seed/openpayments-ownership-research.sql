-- POC seed: bronze.open_payments_ownership / open_payments_research
-- ---------------------------------------------------------------------------
-- The 6-file sample corpus seeded by scripts/seed-bronze.sh does NOT include the
-- Open Payments *Ownership* and *Research* extracts, so these two bronze tables
-- start empty. Their silver `_std` transformers are still defined (full-coverage
-- passthroughs), and the mandatory rule is "a transformer present => its target
-- must hold data". This script fabricates 2000 deterministic POC rows in each
-- bronze table so the `_std` transforms (and anything downstream) populate.
--
-- Idempotent-ish: only inserts when the table is empty (guarded by the runner
-- script). Synthetic rows are clearly tagged (_src_path='poc-seed/...',
-- _ingest_mode='seed') so they are never mistaken for ingested data.
--
-- Run via Trino against the lakehouse catalog, e.g.:
--   docker exec <trino> trino --server http://localhost:8085 -f openpayments-ownership-research.sql

INSERT INTO lakehouse.bronze.open_payments_ownership
  (record_id, program_year, _ingest_ts, _src_path, _src_checksum,
   _src_event_ts, _src_dataset_ver, _kafka_offset, _ingest_mode)
SELECT
  'OWN-' || lpad(cast(n AS varchar), 5, '0'),
  2021 + cast(n % 4 AS int),
  current_timestamp,
  'poc-seed/open_payments_ownership.csv',
  'seed',
  current_timestamp,
  'v1',
  cast(n AS bigint),
  'seed'
FROM UNNEST(SEQUENCE(1, 2000)) AS t(n);

INSERT INTO lakehouse.bronze.open_payments_research
  (record_id, program_year, _ingest_ts, _src_path, _src_checksum,
   _src_event_ts, _src_dataset_ver, _kafka_offset, _ingest_mode)
SELECT
  'RES-' || lpad(cast(n AS varchar), 5, '0'),
  2021 + cast(n % 4 AS int),
  current_timestamp,
  'poc-seed/open_payments_research.csv',
  'seed',
  current_timestamp,
  'v1',
  cast(n AS bigint),
  'seed'
FROM UNNEST(SEQUENCE(1, 2000)) AS t(n);
