# iceberg-ops-policy

## Partition strategy per layer

| Layer | Table | Partition transform | Rationale | Bucket count |
|-------|-------|---------------------|-----------|--------------|
| Bronze | nppes_npi | `days(_ingest_ts), bucket(64, NPI)` | Monthly full snapshot. Day partition isolates each monthly load (12 partitions/year). NPI bucketing (64) keeps file count per partition ~150 files at 256 MB each for 9.55 M rows / 330 cols, enables predicate pushdown on NPI lookups, and avoids tiny-file explosion. | 64 |
| Bronze | nppes_othername | `days(_ingest_ts)` | 0.85 M rows / 4 cols — fits in ~5 files per snapshot. No bucketing needed; cardinality too low to benefit. | — |
| Bronze | nppes_pracloc | `days(_ingest_ts), bucket(16, NPI)` | 1.19 M rows / 10 cols. Light bucketing on NPI to align join keys with `nppes_npi`. | 16 |
| Bronze | nppes_endpoint | `days(_ingest_ts)` | 0.60 M rows / 19 cols. Below bucketing threshold. | — |
| Bronze | nppes_npi_weekly_delta | `days(_ingest_ts), bucket(32, NPI)` | Append-delta pattern. Day partition naturally aligns with weekly cadence (4-5 partitions/month). Smaller bucket count than monthly full because per-batch row volume is ~1-2% of full. | 32 |
| Bronze | nppes_deactivation | `days(_ingest_ts)` | Tiny table (2 cols), single-digit MB per snapshot. | — |
| Bronze | dac_national | `days(_ingest_ts), bucket(16, NPI)` | 3.38 M rows / 31 cols, twice-monthly. ~24 partitions/year. NPI bucketing keeps join-with-NPPES alignment. | 16 |
| Bronze | op_general_payments | `Program_Year, bucket(128, NPI)` | 15.4 M rows/year, 91 cols. Annual append. Program_Year is the natural query filter (analysts always scope by year). Bucket NPI heavily (128) so single-NPI lookups touch ~1 file per year. | 128 |
| Silver | silver_provider | `bucket(64, NPI)` | Denormalized provider master. NPI is the primary access key. No date partition — silver is current-state denormalized. 64 buckets keeps ~150 MB files for ~9.5 M providers. | 64 |
| Silver | silver_provider_location | `bucket(64, NPI), truncate(2, state)` | Co-located with silver_provider on NPI; state truncate enables geo-scoped scans. | 64 |
| Silver | silver_provider_payments | `Program_Year, bucket(128, NPI)` | Inherits OP cadence; NPI-aligned with silver_provider for cross-table joins. | 128 |
| Silver | silver_provider_affiliations | `bucket(64, NPI)` | Hospital CCN + group PAC affiliations; NPI-keyed. | 64 |
| Gold | gold_provider_360 | `bucket(64, NPI)` | Wide mart, single-NPI lookup pattern from UI. CoW because read-heavy and overwrites are bulk daily. | 64 |
| Gold | gold_payments_by_specialty_year | `Program_Year, truncate(10, Primary_Specialty)` | Aggregation mart. Specialty cardinality ~300, truncate(10) gives ~30-50 partitions/year — sized for Trino scan efficiency. | — |
| Gold | gold_geo_provider_density | `truncate(2, state), bucket(32, county_fips)` | Geo dashboards. State (52 values) + county bucket. | 32 |
| Gold | gold_taxonomy_rollup | `truncate(2, taxonomy_code)` | Low-cardinality dim-like mart, CoW. | — |

## Write modes per layer

**Bronze = CoW append-only**
- `write.format.default=parquet`, `write.delete.mode=copy-on-write`, `write.update.mode=copy-on-write`, `write.merge.mode=copy-on-write`.
- Raw fidelity mandate: Bronze is a verbatim log of every accepted pointer message. No update path is ever taken; each batch is an `INSERT` only. CoW is irrelevant in steady state (no deletes/updates) but explicitly set to fail-loud if someone tries.
- Justification: replay/audit requires that any Bronze row at snapshot S be byte-identical to the source file. MoR would introduce delete files that complicate forensic queries.

**Silver = MoR with position-deletes**
- `write.delete.mode=merge-on-read`, `write.update.mode=merge-on-read`, `write.merge.mode=merge-on-read`, `write.delete.granularity=file`.
- Update pattern: streaming `foreachBatch` does `MERGE INTO silver_provider USING <batch> ON NPI WHEN MATCHED UPDATE ... WHEN NOT MATCHED INSERT ...`. Every monthly NPPES full snapshot rewrites ~9.5 M rows worth of upserts; CoW would rewrite the entire table each cycle (cost-prohibitive at 50-80 GB/run).
- **Position-delete vs equality-delete tradeoff:**
  - *Equality-delete*: cheap on write (just write the key + value), expensive on read (full anti-join against every data file containing the key). Read amplification grows with delete-file count.
  - *Position-delete*: requires the writer to locate the row's exact `(file_path, position)` first — adds a small lookup per merge. Reads are O(1) per data file (binary search position index). Compaction merges them cleanly.
  - **Recommendation: position-delete for POC.** Iceberg 1.4+ has stable position-delete MERGE in Spark. Trino reads them natively without join amplification. Equality-delete is only worth it for blind-delete CDC streams where you don't have positions — not our case (we always read the matching row in the MERGE plan).
- Set `write.delete.mode=merge-on-read` + `format-version=2`.

**Gold = MoR for facts, CoW for small dims**
- *Facts* (`gold_provider_360`, `gold_provider_payments_fact`): MoR. Incremental updates from Silver via stream MERGE. Row counts in millions; CoW rewrite cost ~5-15 minutes per batch is unacceptable for sub-hour SLA.
- *Small dims* (`gold_taxonomy_rollup`, `gold_specialty_dim`): CoW. <500k rows, full rewrite under 30 seconds, simpler read path for Trino dashboards, no delete-file maintenance overhead.

## File-size targets

| Setting | Bronze (big: nppes_npi, op_general_payments, dac_national) | Bronze (small) | Silver | Gold |
|---|---|---|---|---|
| `write.target-file-size-bytes` | 268435456 (256 MB) | 134217728 (128 MB) | 134217728 (128 MB) | 134217728 (128 MB) |
| `write.parquet.row-group-size-bytes` | 134217728 (128 MB) | 67108864 (64 MB) | 33554432 (32 MB) | 33554432 (32 MB) |
| `write.parquet.page-size-bytes` | 1048576 (1 MB) | 1048576 | 1048576 | 1048576 |
| `write.parquet.compression-codec` | zstd | zstd | zstd | zstd |
| `write.parquet.compression-level` | 3 | 3 | 3 | 3 |
| `write.parquet.dict-size-bytes` | 2097152 | 2097152 | 2097152 | 2097152 |
| `commit.manifest.target-size-bytes` | 16777216 (16 MB) | 8388608 (8 MB) | 8388608 | 8388608 |
| `commit.manifest.min-count-to-merge` | 100 | 100 | 100 | 100 |

- **Recommendation: 256 MB for nppes_npi, op_general_payments, dac_national** (wide-column, sequential scan dominant). 128 MB elsewhere (Iceberg default, better for point lookups via Trino). 256 MB cuts manifest count by ~50% on the big tables and aligns with S3 multipart threshold (256 MB = 32 × 8 MB parts, optimal for AWS PUT throughput).
- No `min-file-size-bytes` config exists in Iceberg directly; small-file avoidance is enforced via the compaction `min-input-files` threshold (set to 5).

## Compaction

| Table | Procedure | Frequency | Strategy | `target-file-size-bytes` | `max-concurrent-file-group-rewrites` | `partial-progress.enabled` |
|---|---|---|---|---|---|---|
| bronze.nppes_npi | `rewrite_data_files` | After each monthly load (1×/month) | `binpack`, `min-input-files=5` | 268435456 | 4 | true |
| bronze.op_general_payments | `rewrite_data_files` | After annual load + quarterly catchup | `binpack`, `sort` on (Program_Year, NPI) | 268435456 | 4 | true |
| bronze.dac_national | `rewrite_data_files` | After each twice-monthly load | `binpack` | 268435456 | 4 | true |
| bronze.nppes_othername / pracloc / endpoint / deactivation | `rewrite_data_files` | Monthly | `binpack`, `min-input-files=10` | 134217728 | 2 | true |
| bronze.nppes_npi_weekly_delta | `rewrite_data_files` | Weekly after each delta | `binpack` | 134217728 | 2 | true |
| silver.* | `rewrite_data_files` | Every 6 hours | `binpack`, `delete-file-threshold=20` | 134217728 | 4 | true |
| silver.* | `rewrite_position_delete_files` | Every 3 hours | default | — | 4 | true |
| gold.gold_provider_360 / facts | `rewrite_data_files` | Every 12 hours | `binpack`, `delete-file-threshold=10` | 134217728 | 4 | true |
| gold.gold_provider_360 / facts | `rewrite_position_delete_files` | Every 6 hours | default | — | 4 | true |
| gold.dims (CoW) | `rewrite_data_files` | Weekly | `binpack`, `min-input-files=10` | 134217728 | 2 | true |

Spark call template:
```sql
CALL system.rewrite_data_files(
  table => 'silver.silver_provider',
  strategy => 'binpack',
  options => map(
    'target-file-size-bytes', '134217728',
    'min-input-files', '5',
    'delete-file-threshold', '20',
    'max-concurrent-file-group-rewrites', '4',
    'partial-progress.enabled', 'true',
    'partial-progress.max-commits', '10'
  )
);

CALL system.rewrite_position_delete_files(
  table => 'silver.silver_provider',
  options => map('max-concurrent-file-group-rewrites','4')
);
```

Compaction jobs run on a dedicated Spark app (`maintenance-svc`) with executor sizing decoupled from streaming apps: 8 executors × 4 cores × 16 GB.

## Snapshot retention

| Layer | `history.expire.max-snapshot-age-ms` | `history.expire.min-snapshots-to-keep` | `history.expire.max-ref-age-ms` | Expiry cadence |
|---|---|---|---|---|
| Bronze | 2592000000 (30 days) | 30 | 7776000000 (90 days) | Daily 02:00 UTC |
| Silver | 604800000 (7 days = 168 h) | 50 | 2592000000 (30 days) | Daily 02:15 UTC |
| Gold | 2592000000 (30 days = 720 h) | 100 | 7776000000 (90 days) | Daily 02:30 UTC |

Spark call:
```sql
CALL system.expire_snapshots(
  table => 'bronze.nppes_npi',
  older_than => TIMESTAMP '2026-05-05 00:00:00',
  retain_last => 30,
  max_concurrent_deletes => 8,
  stream_results => true
);
```

**Special snapshots — tagged for time travel:**
- Every monthly NPPES baseline load auto-creates tag `nppes_baseline_YYYY_MM` on bronze.nppes_npi, silver.silver_provider, gold.gold_provider_360 (3 tags per monthly cycle).
- Every Open Payments program-year load tags `op_py_YYYY` on bronze.op_general_payments and silver.silver_provider_payments.
- Tag retention: 36 months (3 years rolling) via `max-ref-age-ms`. Tags survive snapshot expiry because Iceberg refuses to expire a snapshot reachable from a tag.

Tag creation (auto, from control-plane after load success):
```sql
ALTER TABLE bronze.nppes_npi CREATE TAG `nppes_baseline_2026_06`
  AS OF VERSION <snapshot_id>
  RETAIN 1095 DAYS;
```

## Schema evolution rules

**Allowed without migration playbook (producer-svc auto-applies):**
- Add column (nullable, no default required; Iceberg fills NULL for historical rows).
- Reorder columns.
- Rename column at the *Iceberg level only* (Iceberg tracks by field-id, not name — safe). Not allowed if downstream Spark/Trino jobs reference the old name in SQL literals; this is a code-level concern, not a schema concern.
- Widen type: `int → long`, `float → double`, `decimal(P,S) → decimal(P',S)` where `P' > P` and `S' = S`.
- Promote: `date → timestamp_ntz` is NOT supported by Iceberg; blocked.

**Requires migration playbook (control-plane-api blocks, requires human approval):**
- Drop column (breaks downstream silver/gold transformers).
- Narrow type (`long → int`, decimal scale down).
- Type-incompatible: `string → int`, `timestamp → string`, etc.
- Rename column when downstream consumers exist (control-plane-api walks the DAG, blocks if any consumer references the old name).
- Required-field changes: making a nullable column required.

**Where the rule lives:**
- **producer-svc (Java 21, Spring Boot 3):** `com.hilabs.dl.producer.schema.SchemaEvolutionGuard` — invoked before publishing pointer message. Loads current Iceberg schema via REST catalog API, compares to `schema_hint_uri` from the drop, classifies the diff as `SAFE` / `BLOCKED` / `REQUIRES_APPROVAL`. SAFE proceeds; BLOCKED returns 4xx to landing-watcher; REQUIRES_APPROVAL parks the pointer in `landing/quarantine/` and emits a Kafka message to `control.events.schema_review`.
- **control-plane-api (Java 21, Spring Boot 3):** `com.hilabs.dl.cp.schema.SchemaReviewService` — UI surface for the parked pointers. Approver clicks "apply migration", which triggers a Spark maintenance job that runs the ALTER TABLE + downstream invalidations.
- **Scala transformers:** schema mismatch at runtime is a fatal job error (do NOT auto-cast). The control-plane shows the failed job; operator must redeploy with updated case class.

## Branching & tagging

**Recommendation for POC: tags only, no branches.**

- **Tags** (`nppes_baseline_YYYY_MM`, `op_py_YYYY`) on the snapshot ID at the end of every successful monthly/annual load. Analyst queries: `SELECT * FROM silver.silver_provider VERSION AS OF 'nppes_baseline_2026_05'`. This satisfies the "May 2026 NPPES baseline" use case without branching complexity.
- **Branches are skipped for POC** because:
  - Each branch fragments compaction (`rewrite_data_files` operates per-ref; branches double the maintenance surface).
  - Trino branch support exists but UI/UX in our control-plane DAG view doesn't model branches yet.
  - Streaming `foreachBatch` MERGE on a branch requires extra wiring (Spark Iceberg branch writes need `WAP` ID config) that's not justified at POC scale.
- **GA revisit triggers:** when we need (a) shadow-write A/B for a new silver model, (b) hot-fix replay isolated from prod main, or (c) audit branch for regulator queries.

## Orphan-file & metadata cleanup

| Procedure | Cadence | Parameters |
|---|---|---|
| `remove_orphan_files` | Weekly, Sunday 03:00 UTC | `older_than => current_timestamp - INTERVAL 14 DAYS`, `max_concurrent_deletes => 16` |
| `rewrite_manifests` | Conditional — when `summary['total-data-manifest-files'] > 200` OR `summary['total-delete-manifest-files'] > 50` per table, checked daily | `use_caching => true` |

`remove_orphan_files` is dangerous if a concurrent write is in flight; the maintenance-svc acquires a per-table catalog lock (Postgres advisory lock via the JDBC catalog) before running.

Manifest rewrite trigger (control-plane cron, checks every 24 h):
```sql
SELECT table_name,
       summary['total-data-manifest-files']::int AS data_manifests,
       summary['total-delete-manifest-files']::int AS delete_manifests
FROM <catalog>.<ns>.snapshots
WHERE parent_id IS NULL
  AND (summary['total-data-manifest-files']::int > 200
    OR summary['total-delete-manifest-files']::int > 50);
```
Trigger:
```sql
CALL system.rewrite_manifests(table => 'silver.silver_provider', use_caching => true);
```

## Cost guardrails

**Enforced at table-create (catalog-level template applied by control-plane-api):**

| Property | Value | Purpose |
|---|---|---|
| `history.expire.max-snapshot-age-ms` | Layer-specific (30d/7d/30d) | Hard cap on snapshot retention so a misconfigured retention job can't grow metadata unbounded. |
| `commit.retry.num-retries` | 4 | Caps optimistic-concurrency retry cost. |
| `commit.retry.min-wait-ms` | 100 | |
| `commit.retry.max-wait-ms` | 60000 | |
| `write.metadata.previous-versions-max` | 100 | Cap on metadata.json history kept (otherwise it grows linearly forever). |
| `write.metadata.delete-after-commit.enabled` | true | Auto-delete old metadata.json files. |
| `write.spark.fanout.enabled` | false | Force sorted writes; prevents tiny-file explosion when input is unsorted. |
| `write.distribution-mode` | hash | Forces a shuffle by partition keys before write → consistent file sizes, no fanout. |

**Warehouse usage quota (POC: log-only, not enforced):**
- Threshold for prod: refuse new writes when warehouse footprint > 5 TB (S3 storage cost ~$115/month at us-east-1 standard) OR per-table footprint > 1 TB.
- Implementation: control-plane-api runs `SELECT sum(file_size_in_bytes) FROM <ns>.<table>.files` nightly, stores in `warehouse_usage` Postgres table, exposes in UI Settings → Quotas.
- For POC: log warnings at 80% / 90% / 100% of threshold to `control.events.cost_alerts` Kafka topic; UI shows red banner; writes continue.

**Per-job guardrails:**
- Streaming app `trigger=ProcessingTime("60 seconds")` for Bronze, `30 seconds` for Silver, `2 minutes` for Gold. Caps commit frequency → caps snapshot growth.
- `maxOffsetsPerTrigger=500000` on Kafka source. Caps batch size → caps single-commit S3 write volume.

## Catalog-level config

**Postgres JDBC catalog (Postgres 16):**

```properties
catalog.type=jdbc
catalog.uri=jdbc:postgresql://datalake-catalog.<env>.internal:5432/iceberg_catalog
catalog.jdbc.user=iceberg_catalog_rw
catalog.jdbc.password=<vault-injected>
catalog.jdbc.schema-version=V1
catalog.warehouse=s3://warehouse/
catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
catalog.s3.endpoint=https://s3.<region>.amazonaws.com   # MinIO local: http://minio:9000
catalog.s3.path-style-access=false                      # MinIO local: true
catalog.lock-impl=org.apache.iceberg.jdbc.JdbcLockManager
catalog.lock.table=iceberg_catalog_locks
catalog.lock.acquire-interval-ms=500
catalog.lock.acquire-timeout-ms=180000
catalog.lock.heartbeat-interval-ms=3000
catalog.lock.heartbeat-timeout-ms=15000
```

Postgres-side bootstrap:
```sql
CREATE TABLE iceberg_catalog_locks (
  entity_id TEXT PRIMARY KEY,
  owner_id TEXT NOT NULL,
  acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON iceberg_catalog_locks (heartbeat_at);

-- Performance indexes on the catalog tables Iceberg creates:
CREATE INDEX iceberg_tables_catalog_namespace
  ON iceberg_tables (catalog_name, table_namespace);
CREATE INDEX iceberg_namespace_properties_lookup
  ON iceberg_namespace_properties (catalog_name, namespace);
```

**Connection pool sizing (HikariCP, shared across services):**

| Consumer | Pool size | Idle timeout | Max lifetime | Notes |
|---|---|---|---|---|
| Spark transformers (per executor JVM) | min 2, max 8 | 30 s | 30 min | 1 pool per executor; ~10 executors × 8 = 80 max from Spark side per app. |
| Spark maintenance-svc | min 2, max 16 | 30 s | 30 min | Higher because procedures (`expire_snapshots`, `rewrite_data_files`) hold catalog connections longer. |
| Trino coordinator | min 4, max 32 | 60 s | 60 min | Trino reuses connections heavily for metadata reads. |
| control-plane-api | min 4, max 20 | 60 s | 30 min | Burst on UI loads. |
| producer-svc | min 2, max 8 | 60 s | 30 min | Schema reads only. |

Postgres `max_connections` sized at 400 (POC) with PgBouncer in transaction-pooling mode for Trino and control-plane-api; direct connections for Spark (sessions hold transactions across procedure calls, incompatible with PgBouncer transaction pooling).

## Failure / recovery

**Spark job dies mid-batch:**
- Iceberg writes are *atomic at the snapshot level*: a snapshot is only visible after the commit to the catalog succeeds (`UPDATE iceberg_tables SET metadata_location=...` in Postgres). If the Spark job dies before the commit, the partially-written data files exist in S3 but no snapshot references them → readers see the pre-batch state.
- Orphaned data files are reclaimed by the next scheduled `remove_orphan_files` (within 14 days of being orphaned).
- Structured Streaming checkpoint (`_checkpoint/` per app, S3-backed) is *not* committed atomically with the Iceberg snapshot — but the Iceberg sink uses `IcebergSink`'s 2-phase commit so the checkpoint advances only after the snapshot commits. On restart the app re-reads from the last committed Kafka offset and re-processes the failed micro-batch. End-to-end exactly-once is achieved because the MERGE INTO is idempotent on the primary key.
- **Operational SLA:** stream restart within 5 minutes from control-plane Job Control panel; no data loss; possible delay = (time-to-detect + restart-time + replay-from-last-offset).

**Corrupted manifest recovery:**
- Symptom: `org.apache.iceberg.exceptions.RuntimeIOException: Failed to read manifest list ...` or checksum mismatch.
- First-line fix: roll forward by rewriting the manifest list at the same snapshot.
  ```sql
  CALL system.rewrite_manifests(
    table => 'silver.silver_provider',
    use_caching => false
  );
  ```
  This regenerates the manifest list from data-file metadata (which lives in the manifest files themselves) — does not touch data, only metadata.
- If a *data* manifest is corrupt (not just the manifest list): rollback to the previous good snapshot.
  ```sql
  CALL system.rollback_to_snapshot(table => 'silver.silver_provider', snapshot_id => <prev_good>);
  ```
  Then replay the failed Kafka offsets via "Replay pointer" in the Job Triggers UI.
- If metadata.json itself is corrupt in S3 (rare; multi-part upload failure): the catalog row in Postgres points to a specific `metadata_location`. Find the previous metadata.json under `s3://warehouse/<ns>/<table>/metadata/v<N-1>.metadata.json` and run:
  ```sql
  UPDATE iceberg_tables
     SET metadata_location='s3://warehouse/.../v<N-1>.metadata.json'
   WHERE table_namespace='silver' AND table_name='silver_provider';
  ```
  Then `CALL system.register_table` is NOT needed (row already exists); just restart Spark sessions to drop cached metadata.
- **Last resort — `register_table`:** if the catalog row is lost entirely:
  ```sql
  CALL system.register_table(
    table => 'silver.silver_provider',
    metadata_file => 's3://warehouse/silver/silver_provider/metadata/v<N>.metadata.json'
  );
  ```

**Recovery automation in control-plane-api:**
- `RecoveryService` exposes one button per failure class: "Rewrite manifests", "Rollback to snapshot", "Re-register from metadata.json".
- Each action is gated by a 2-person approval flow in prod; single-click in POC.
- Every recovery action writes an audit row to `control_plane.recovery_events` and publishes to `control.events.recovery` Kafka topic for the metrics dashboard.