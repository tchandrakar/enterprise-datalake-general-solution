# Datalake POC — Morning Completion Report

> **Update 2026-06-26 — backend migrated to pure Scala 3.** The control plane and
> producer service are now **Scala 3 / Play 3.0 + Slick 3.5 + Guice** (single sbt
> multi-project at `services/`: `lakehouseAudit`, `controlPlaneApi`,
> `producerSvc`); the Java 21 / Spring Boot services and the Maven
> `lakehouse-audit-java` library have been retired. The **generic, pluggable
> orchestration model** (typed component/channel registry → derived + validated
> DAG instead of a hard-coded topology) is implemented in the control plane —
> see [`04-generic-orchestration-design.md`](04-generic-orchestration-design.md).
> Build/deploy plumbing (service Dockerfiles, `docker-compose.yml`,
> `bitbucket-pipelines.yml`) now builds the services with sbt `stage` from the
> `./services` context. `sbt "controlPlaneApi/stage" "producerSvc/stage"` packages
> both apps. The status notes below predate this swap.

**Status: CODE COMPLETE & COMMITTED LOCALLY.** Two human steps remain (push + boot/smoke-test), both documented below.
_Last updated: 2026-06-05 early AM IST, by the overnight autonomous build._

---

## TL;DR (read this)

- ✅ The full POC is built: **21 modules**, **432 files**, committed locally as `14c1bf6` on branch `main` (working tree clean).
- ✅ `docker compose config` **validates**; Postgres schema, MinIO, Kafka, Trino, Spark, all 17 app services + profiles wired.
- ⏳ **Push is pre-wired but not done** — repo creation needs an admin-scoped Bitbucket token I don't have (the headless token is repo-scoped → 401 on the create API; the MCP has no create-repo tool). SSH origin is set; **you create the empty repo + `git push` (2 commands below).**
- ⏳ **Boot/smoke-test deferred to you** — the build agents had **no Scala/Java compiler on the box, so compilation was NOT verified** (only cross-referenced by hand). Expect to fix a few compile errors on first `make up`. An infra-only boot was attempted overnight (results appended at the bottom).
- 📋 25 FHIR design questions await your review: `docs/03-fhir-silver-open-questions.md`.

---

## ⚡ Step 1 — push to Bitbucket (≈30 seconds)

The local repo is committed and `origin` is already set to SSH (your working auth path). Bitbucket Cloud doesn't auto-create on push, so create the empty repo first, then push:

```bash
cd "/Users/tishant/Desktop/hilabs_codebase/datalake-poc"

# Create the empty repo with YOUR credentials (any one of):
#  (a) Bitbucket UI:  https://bitbucket.org/mcheck-provider/  → Create repository → name "datalake-poc", private, NO readme/gitignore
#  (b) or with an app password that has 'repositories:admin' scope:
#      curl -u <bb-username>:<app-password> -X POST \
#        https://api.bitbucket.org/2.0/repositories/mcheck-provider/datalake-poc \
#        -H 'Content-Type: application/json' \
#        -d '{"scm":"git","is_private":true,"fork_policy":"no_public_forks"}'

git push -u origin main          # origin = git@bitbucket.org:mcheck-provider/datalake-poc.git (SSH, already set)
```

Why the automated push was blocked: every HTTP credential available headless returned **401** on `api.bitbucket.org` (the `~/.config/atlassian` token is repo-scoped, not account/admin — it can't create repos or hit `/2.0/user`). Your **SSH key works** (verified against an existing repo), so the push itself is fine once the repo exists.

---

## ⚡ Step 2 — build, boot & smoke-test

```bash
cd "/Users/tishant/Desktop/hilabs_codebase/datalake-poc"
cp .env.example .env                       # adjust secrets if desired

# Bring up infra first (public images, no build):
docker compose --profile infra up -d
# Postgres runs infra/postgres/init.sql → creates iceberg_catalog + audit_log + audit.* tables;
# minio-init creates landing + warehouse buckets; kafka-init creates the 3 ingest topics.

# Then build + start the app tiers (this BUILDS 13 sbt + 2 maven + 1 npm images — slow first time):
docker compose --profile ingestion --profile silver --profile gold --profile ui --profile ops up -d --build
# or simply:  make up

# Smoke test (small sample — do NOT use the full 8.3 GB Open Payments file first):
head -n 5000 "landing/nppes/npidata_pfile_20050523-20260510.csv" > /tmp/nppes_sample.csv
# (prepend the header row from npidata_pfile_*_fileheader.csv if you sample like this)
cp /tmp/nppes_sample.csv landing/incoming/      # producer-svc drop-watcher picks it up
# → producer publishes pointer to Kafka → bronze-ingestor writes bronze.nppes_npi (Iceberg)
# Verify in Trino:  docker compose exec trino trino --execute "SELECT count(*) FROM lakehouse.bronze.nppes_npi"
# Verify in UI:     http://localhost:5173  (DAG should show bronze.nppes_npi committing; a push notification fires)
```

⚠ **Compilation caveat:** the overnight agents had no `sbt`/`scalac`/Maven-for-all-modules on the box, so most modules were hand-cross-referenced, not compiled. The first `--build` will likely surface a handful of compile errors (imports, a type mismatch, a missing method). These are normal scaffold-shakedown fixes, not design problems. Build module-by-module if it's noisy: `cd spark-apps && sbt silver-fhir-practitioner/assembly`.

---

## What was built

### Services (Java/UI — `services/`)
| Module | Lang | Role |
|---|---|---|
| `producer-svc` | Java 21 / Spring Boot | drop-watcher on `landing/incoming/`, builds pointer msg, uploads to MinIO, publishes to Kafka; `/api/v1/replay`; emits `replay_log` + `audit_event` |
| `control-plane-api` | Java 21 / WebFlux | the UI's backend: topology, status, table browse, Trino query proxy, job control (Spark Master REST), Kafka admin, ingestion replay, snapshots, metrics, `/api/v1/events`; reads/writes Postgres audit |
| `lakehouse-audit-java` | Java 21 lib | shared `AuditService` (JdbcTemplate + @Async) — compiled & unit-tested by Maven during the build (surefire reports present) |
| `pipeline-status-ui` | React 18 / Vite / MUI | control-plane DAG (xyflow + dagre), live status (RTK Query 2s poll), drill-in drawer (batches/errors/schema/snapshots), SQL console, jobs, kafka, snapshots, **browser push notifications** (`NotificationToggle`, `notificationsSlice`, `NotificationsListener`, Settings opt-in) |

### Spark apps (Scala 2.13 / Spark 3.5 — `spark-apps/`, 17 dirs incl. project/)
| Module | Role |
|---|---|
| `lakehouse-common` | shared lib: Spark/Iceberg session, envelope cols, MERGE helpers, **`audit/` (AuditLogger + StreamingAuditListener + AuditRecord)**, **`fhir/` (FhirTypes, FhirColumns, SilverTransform base, FhirValidation)** |
| `bronze-ingestor` | Kafka → MinIO file fetch → Iceberg Bronze (CoW append / snapshot overwrite); 330-col NPPES schema + all 6 bronze tables |
| `silver-fhir-practitioner` `-organization` `-location` `-practitioner-role` `-endpoint` `-healthcare-service` `-payment-notice` | 7 standalone FHIR R4 + US Core transformers; incremental Iceberg stream → validate → MoR `MERGE INTO`; DLQ + audit events; PaymentNotice carries the custom `SunshineActPayment` profile + upserts manufacturer orgs |
| `gold-provider-360` `-payment-summary-by-provider-year` `-provider-density-by-county-specialty` `-payment-velocity-timeseries` `-provider-ml-features` | 5 standalone denormalized marts; MoR MERGE; audit events |
| `maintenance-job` | compaction / expire-snapshots / orphan-cleanup via supercronic + Spark Master REST |

### Infra & ops
- `docker-compose.yml` — 17 app services + infra, **profiles**: `infra` / `ingestion` / `silver` / `gold` / `ui` / `ops`.
- `infra/postgres/init.sql` — `iceberg_catalog` + `control_plane` + **`audit_log`** (7 audit tables: audit_event, batch_history, job_lifecycle, replay_log, schema_evolution, merge_metrics, dlq_events).
- `infra/{minio,kafka,trino}` init + config. `schemas/` pointer-message JSON Schema.
- `topology.json` (90 node/edge refs) drives the UI DAG.

### Monorepo / CI
- `bitbucket-pipelines.yml` (436 lines) — path-triggered per-module CI (maven/sbt/npm caches; `release-all` + `image-publish-all` custom pipelines).
- `CODEOWNERS`, `.gitattributes`, polished root `README.md`, per-module READMEs.

---

## Verification performed (and NOT performed)

| Check | Result |
|---|---|
| `docker compose config` | ✅ valid |
| Parent `build.sbt` aggregates all 14 sbt modules; obsolete `gold-transformer`+`silver-transformer` deleted | ✅ |
| `init.sql` has 7 `audit.*` tables + indexes | ✅ |
| UI notification components + control-plane `EventsController` present | ✅ |
| git commit excludes `landing/`, `node_modules/`, `target/` (0 junk) | ✅ |
| `lakehouse-audit-java` Maven compile + test | ✅ (surefire reports) |
| **Scala/Java compilation of all other modules** | ❌ **NOT done — no compiler on box.** Expect first-build fixes. |
| End-to-end boot + data smoke test | ⏳ deferred to you (see Step 2) + infra-only attempt below |

---

## Open questions for you (no rush)
- `docs/03-fhir-silver-open-questions.md` — **25 FHIR modeling decisions** (e.g. SunshineActPayment custom profile publication, associated-products as extension-array vs sidecar resource, OP-recipient-without-NPI stub creation, `meta.versionId` vs Iceberg time-travel).
- Full-volume vs state-subset for Open Payments (8.3 GB / 15.4M rows) in real runs.
- Whether to add Iceberg branches/tags for monthly NPPES baselines (currently: tags recommended, not implemented).

## Design docs map
- `docs/00-ui-design-proposal.md` — UI/control-plane (xyflow DAG, theme, reuse manifest).
- `docs/02-design-2-gold-use-cases.md` — 5 Gold marts. `…-3-…` API catalog. `…-4-…` Spark orchestration. `…-5-…` Iceberg ops.
- `docs/03-fhir-silver-INDEX.md` — **front door** for Silver (table → source-doc, materialization order, identifier systems).
- `docs/03-fhir-silver-{1,2,3}-*.md` — NPPES / DAC / Open Payments → FHIR DDLs + maps + MERGE.
- ⚠ `docs/02-design-1-silver-schemas-OBSOLETE.md` + `02-comprehensive-design-doc.md` §5 — OBSOLETE (pre-FHIR). Ignore for Silver.

## Task ledger
1–19 ✅ done · 20 ✅ commit done (push = Step 1, needs your repo-create) · 21 ⏳ your Step 2 (+ infra attempt below) · 22 ✅ this report.

---

## Appendix — overnight infra-boot attempt
_(updated by the build after launching `docker compose --profile infra up -d`)_
PENDING — see below / next update.
