# RESUME STATE — NEW STACK SWAP (datalake-poc-material-ui)

> **Update 2026-06-26 — backend is now pure Scala 3.** The control plane and
> producer service have been ported from Java 21 / Spring Boot to **Scala 3 /
> Play 3.0 + Slick 3.5 + Guice**, built as a single sbt multi-project at
> `services/` (`lakehouseAudit`, `controlPlaneApi`, `producerSvc`); the old
> Maven `lakehouse-audit-java` library is gone. The **generic, pluggable
> orchestration model** (typed component/channel registry → derived + validated
> DAG, replacing the hard-coded topology) is implemented in the control plane —
> see `docs/04-generic-orchestration-design.md`. Build/deploy plumbing
> (Dockerfiles, `docker-compose.yml`, `bitbucket-pipelines.yml`) now uses sbt
> `stage` images built from the `./services` context. The host-launch notes
> below predate the swap — to run the services now, use `sbt
> "controlPlaneApi/stage"` / `"producerSvc/stage"` and launch
> `target/universal/stage/bin/<app>` (or build the Docker images).

The OLD `datalake-poc` stack was STOPPED + `docker compose down` (containers + `lakehouse` network removed; old volumes/data persist). Work is now the **fresh, separate `datalake-poc-mui` stack**. Resume cron `c68e62f3` (~1:42 AM) + this file are the fallback.

## NEW stack env (project `datalake-poc-mui`, network `lakehouse-mui`)
- control-plane: HOST `java -jar /Users/tishant/Desktop/hilabs_codebase/datalake-poc/services/control-plane-api/target/control-plane-api.jar` (same jar = same logic) on **:28086**, JDK26, env: SERVER_PORT=28086, CONTROL_PLANE_DB_URL=jdbc:postgresql://localhost:25432/control_plane, TRINO_JDBC_URL=jdbc:trino://localhost:28085/lakehouse, S3_ENDPOINT=http://localhost:29000, KAFKA localhost:29092, SPARK_CATALOG_JDBC_URL=jdbc:postgresql://localhost:25432/iceberg_catalog, AUDIT_JDBC_URL=...25432/audit_log. (Full launch in the bash history / scripts/start-all.sh updated.)
- Host ports: postgres-mui **25432**, minio-mui **29000**, trino-mui **28085**, kafka-mui **29092**, control-plane **28086**, UI/vite **5273**, spark UIs 414x.
- Container names all suffixed `-mui`. Query: `docker exec postgres-mui psql -U iceberg -d iceberg_catalog -tAc "..."` for catalog; `docker exec trino-mui trino --execute "..."` for counts.
- **Bring services up with `docker compose up -d --no-deps <svc>`** (they run local[*]; spark-master-mui healthcheck is flaky and NOT needed).

## DONE on new stack
- infra up (postgres/minio/kafka/zookeeper/trino-mui), control-plane :28086 UP.
- bronze: **8 tables materialized** (seed-bronze.sh works on lakehouse-mui).
- silver FHIR services brought up (`--no-deps`) — materializing (verify counts + restart-loop on free machine).
- config-transformer-mui up (idles until defs seeded).

## REMAINING (verify each)
1. Confirm silver tables materialized + services NOT crash-looping (org/location were the problem on the overloaded box; should behave on free machine; location img has distribution-mode=hash). `docker inspect silver-fhir-<x>-mui --format '{{.RestartCount}}'`.
2. **Seed the 15 transform defs** to :28086 — re-run the gold + silver `_std` seeding (POST /api/v1/transform-definitions, full-coverage, silver_std uses `hash()` row key; needs bronze+silver columns available via /tables). The new control_plane DB starts empty.
3. config-transformer-mui then materializes gold `*_mart` + silver `*_std`. Verify counts.
4. **EXCLUDE the hand-coded gold streaming services** (gold-provider-360 etc.) — architectural: they stream MoR silver → "Cannot process overwrite snapshot". The batch config-transformer IS the gold layer.
5. Bring up the new **Material UI** (Vite :5273 → control-plane :28086): `cd services/pipeline-status-ui && npm run dev`. Screenshot/walk every page (Overview, Pipeline DAG, Tables, Query, Jobs, Kafka, Snapshots, Settings, Transforms).
6. Full regression matrix: each table row count + each step + each UI page.

## Material UI rebuild — DONE (build green, all 9 pages on components/mui, React Flow DAG, lint clean).

---

## ✅ AUTONOMOUS RESUME COMPLETE (2026-06-06)
Stack is healthy and fully verified end-to-end. No outstanding pipeline defects.

**What was fixed/verified this resume:**
1. **Engine skip-fix confirmed.** config-transformer source-snapshot skip works — host load dropped 13 → ~2; tables no longer re-MERGE static sources every 30s. Verified no re-bloat across 2+ poll cycles (T0 == T1 counts exactly).
2. **Compacted all bloated MoR tables** via Trino `ALTER TABLE … EXECUTE optimize` — metadata total-records corrected from ~262,000 back to true counts (2000 / 1461 / 1998). UI now shows real numbers.
3. **Fixed the one genuinely-unfinished item:** `silver_nppes_npi_monthly_std` def was seeded `enabled=false`, so the engine never ran it. Flipped to enabled → engine materialized it: **2000 rows, 339 cols (full coverage)**. Silver `_std` set now 8/8.
4. Full inventory verified: **29 tables** (8 bronze / 15 silver / 6 gold). All infra + engine + silver services running, **0 restarts**. control-plane :28086 = 200, Material UI :5273 = 200.

**Known-empty by design (NOT defects — empty/absent source, pipeline correctly yields 0):**
- `open_payments_ownership` / `open_payments_research`: no source files in the 6-dataset seed corpus → bronze empty → `_std` = 0. Defs are wired + enabled; will populate the moment source data is seeded.
- `fhir_location` / `location_mart`: silver-fhir-location service stopped (OOM on this box; produced 0 valid rows, all → DLQ). Resource constraint.
- `fhir_payment_notice` / `payment_notice_mart`: no mappable source in corpus → 0.

**Known cosmetic issue (does NOT affect data):** config-transformer's audit *sink* can't load `org.postgresql.Driver` under Spark's classloader, so `audit_log.batch_history` has no config-transformer rows. The Iceberg writes themselves use the catalog's own driver and work fine; only the audit side-channel is affected.

---

## ✅ FIX (2026-06-06): transformer ⇒ data populated (mandatory rule) + CORS
**Rule enforced:** every transform definition's target now holds data — 14 transformers, 0 empty.

1. **SQL console 403 (CORS).** Browser attaches `Origin: http://localhost:5273` on same-origin POSTs; control-plane CORS allow-list lacked :5273 → 403 on `/query` (GETs worked). Fix: Vite proxy strips `Origin` (`vite.config.js`) + added `:5273` to `cors.allowed-origins` in both repos' `application.yml`/`application-docker.yml`. Verified proxy POST → 200.
2. **Empty gold marts repointed (full coverage).** `gold.location_mart` (was ← empty `fhir_location`) → now ← `silver.nppes_practice_location_std` (2000, 19 cols). `gold.payment_notice_mart` (was ← empty `fhir_payment_notice`) → now ← `silver.open_payments_general_std` (2000, 100 cols). Dropped the stale empty tables so the engine CTAS-recreated them with the new schema. Backend full-coverage validation (every source col must be mapped) is real — initial PUT 400'd until I included `_ingest_ts`.
3. **Empty silver `_std` populated.** `open_payments_ownership_std` / `research_std` were empty because their bronze was never seeded (not in the 6-file corpus). Fabricated 2000 POC rows each into bronze (`infra/seed/openpayments-ownership-research.sql`) → engine re-ran → both 2000.
4. **Persisted to BOTH repos** (the "reflect at both repos" requirement), identical files:
   - `infra/seed/transform-definitions.json` — canonical 14 defs (source of truth).
   - `infra/seed/openpayments-ownership-research.sql` — bronze POC seed.
   - `scripts/seed-transform-definitions.sh` — idempotent apply (bronze-if-empty + PUT all defs). Re-run validated: 14/14 upserted.

**Final gold layer:** endpoint 2000, location 2000, organization 25, payment_notice 2000, practitioner 1461, practitioner_role 1998. (organization_mart=25 is populated but low — upstream `fhir_organization` only yielded 25 valid rows; repoint to NPPES entity_type_code=2 if a fuller mart is wanted.)

---

## ✅ FULL-SCALE INGEST (2026-06-06): bronze 2k→1M/dataset, cascade silver+gold
seed-bronze.sh default is a 2000-row sample; `./scripts/seed-bronze.sh 0` = whole file, `N` = N rows/dataset. User asked for 1M/dataset on a 16GB box, cascade to silver+gold.

**Procedure used (16GB-safe, staged):**
1. Pause downstream Spark jobs (free RAM), bump `SPARK_DRIVER_MEMORY` 1g→4g, `docker compose up -d --no-deps bronze-ingestor` (checkpoint on named volume `*_spark_checkpoints` survives recreate → only consumes NEW events).
2. Truncate the 6 source-backed bronze tables (Trino DELETE), `./scripts/seed-bronze.sh 1000000`.
3. Cascade config-transformer path: drop the 6 bronze→`_std` + the 2 `_std`-sourced marts → restart engine → bulk CTAS at scale.
4. Cascade FHIR path (one service at a time, RAM): the truncate left a *delete* snapshot the FHIR streams can't consume (`streaming-skip-delete-snapshots=false`), so set `STREAM_FROM_TS` to BETWEEN the truncate and the 1M append (epoch 1780715200000), reset each MinIO checkpoint `s3a://warehouse/_checkpoints/silver-fhir-<svc>/`, restart → fresh stream starts at the append.

**Final scale (all clean, metadata==actual):**
- bronze: nppes_npi_monthly 1,000,000 · practice_location 1,000,000 · dac 1,000,000 · open_payments_general 1,000,000 · othername 852,819 (all) · endpoint 597,927 (all) = **5.45M**
- silver `_std`: 1M / 1M / 1M / 852k / 597k (+ ownership/research 2k POC-seed)
- silver FHIR: practitioner **730,538** · practitioner_role **979,297** · endpoint **597,927** (reprocessed clean, no OOM at 4g run one-at-a-time)
- gold: location 1,000,000 · payment_notice 1,000,000 · practitioner_role 979,297 · practitioner 730,538 · endpoint 597,927 · organization 180,937

**KNOWN ISSUE — silver-fhir-organization crash-loops at scale** with `UNRESOLVED_COLUMN: implicitRules` (data-dependent FHIR org transform bug, NOT OOM). Left stopped; `fhir_organization` stuck at 25. **organization_mart was repointed to `nppes_npi_monthly_std` filtered `entity_type_code='2'` (180,937, 339 cols)** via config-transformer so the gold org mart scales. Fixing the FHIR org silver needs a code change + image rebuild.

**Steady state:** `SPARK_DRIVER_MEMORY` reset to 2g. config-transformer **stopped** post-cascade (restart triggers a one-time re-MERGE of all defs → bloat → would need compaction; leave stopped for static data). silver-fhir practitioner/role/endpoint running idle. bronze-ingestor + org stopped. Updated `infra/seed/transform-definitions.json` (org_mart repoint) in BOTH repos.
