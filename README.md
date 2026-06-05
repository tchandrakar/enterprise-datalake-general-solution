# Datalake POC — Iceberg lakehouse for provider data

A local, end-to-end proof-of-concept of an Apache Iceberg lakehouse for HiLabs provider data, driven entirely from a 12-service `docker compose` stack on a single laptop. Three federal datasets (NPPES, CMS Doctors & Clinicians, Open Payments) flow through bronze, silver (FHIR R4 + US Core), and gold layers via Spark Structured Streaming, and a React control plane shows it all live.

## What this repo is

| Concern                | Choice                                                              |
| ---------------------- | ------------------------------------------------------------------- |
| Object store           | **MinIO** — `landing` (raw drops) + `warehouse` (Iceberg)           |
| Table format           | **Apache Iceberg** — Bronze CoW, Silver/Gold MoR                    |
| Catalog                | **Iceberg JDBC catalog on Postgres 16** (namespace `lakehouse`)     |
| Compute                | **Apache Spark 3.5.1** (Scala 2.13.14), 1 master + 1 worker         |
| Interactive SQL        | **Trino 443** (single-node)                                         |
| Streaming bus          | **Kafka 7.6** — `ingest.events.{nppes,dac,openpayments}`            |
| Producer service       | Java 21 / Spring Boot 3.3 drop-watcher + REST replay                |
| Control plane          | Java 21 / Spring Boot WebFlux — REST API for the UI                 |
| UI                     | React 18 + Vite 5 + MUI 5 + RTK Query (polling)                     |
| Silver schema          | **FHIR R4 + US Core 6.x** (separate workflow generates DDLs)        |

The full design lives in `docs/02-comprehensive-design-doc.md` and the per-layer deep-dives next to it.

## Prerequisites

- Docker Desktop (or compatible) with **8 GB+ RAM and 4 CPUs** assigned.
- `make` (GNU Make 3.81+ ships with macOS).
- About **15 GB free disk** for MinIO + Postgres + Spark event logs.
- No JDK/SBT/Node required on the host — everything builds inside containers.

## Quick start

```bash
make env       # creates .env from .env.example (one-time)
make up        # boots the full 12-service stack
make health    # probe every endpoint
make init-data # copies a sample NPPES file into landing/incoming/
```

Then open:

- MinIO console      → http://localhost:9001  (user `minio_admin`)
- Kafka UI           → http://localhost:8089
- Spark Master UI    → http://localhost:8080
- Spark History      → http://localhost:18080
- Trino              → http://localhost:8085
- Control plane API  → http://localhost:8086/actuator/health
- Pipeline UI        → http://localhost:5173

## Architecture at a glance

```
                       +------------------+
                       |   pipeline UI    |   React 18 + RTK Query (polling)
                       |   :5173          |
                       +---------+--------+
                                 |  HTTPS / JSON
                       +---------v--------+
                       | control-plane-api|   Spring Boot WebFlux
                       |   :8086          |   topology / status / browse / replay
                       +-+-----+-----+----+
                         |     |     |
            +------------+     |     +-----------+
            |                  |                 |
   +--------v--------+  +------v------+  +-------v-------+
   |  producer-svc   |  | spark-master|  |    Trino      |
   |  :8090          |  |  REST :6066 |  |   :8085       |
   +--+----+-----+---+  +------+------+  +-------+-------+
      |    |     |             |                 |
      |    |     | (Kafka pointer envelope)      |
      |    |     v             v                 |
      |    | +-----------+  +------------+       |
      |    | | Kafka :29092|  | spark-worker |   |
      |    | | 3 topics  |  | 4G / 2 cores |   |
      |    | +-----------+  +------+-------+    |
      |    |                       |             |
      |    v                       v             v
   +--+----+----+         +--------+------+   +--+----+
   |  MinIO    |          |   Iceberg     |   | Iceberg|
   |  landing  +--------->|   warehouse   |<--+ catalog|
   |  raw/...  |          |  bronze/silver|   |  (PG)  |
   |           |          |  gold         |   |        |
   +-----------+          +---------------+   +--------+

Streams (Structured Streaming, one app per layer):
  Kafka pointer  ->  Bronze CoW append
  Bronze CDC     ->  Silver MoR MERGE INTO     (FHIR R4 / US Core)
  Silver CDC     ->  Gold MoR MERGE INTO       (5 aggregate tables)
```

## Monorepo layout

This is a polyglot monorepo. Java services live under `services/`, Spark/Scala
jobs under `spark-apps/` (one sbt sub-project + container per job), infra
bootstrap under `infra/`, and the authoritative design specs under `docs/`.

```
datalake-poc/
├── bitbucket-pipelines.yml      # path-triggered monorepo CI (per-module steps)
├── CODEOWNERS                   # default reviewers per area
├── .gitattributes               # EOL + binary + linguist rules
├── docker-compose.yml           # full stack, profile-gated (see "Profiles")
├── Makefile                     # day-to-day wrappers over compose
├── .env.example                 # copy → .env (make env)
├── README.md                    # you are here
│
├── docs/                        # design docs + STATUS (authoritative specs)
│   ├── STATUS.md                # living build checkpoint / resume guide
│   ├── 03-fhir-silver-INDEX.md  # FHIR Silver front door (table → source map)
│   └── 0*-*.md                  # UI, gold use-cases, orchestration, ops policy
│
├── infra/                       # container bootstrap
│   ├── minio/init.sh            # landing + warehouse buckets
│   ├── postgres/init.sql        # iceberg_catalog + control_plane + audit_log DBs
│   ├── kafka/init.sh            # ingest.events.* topics
│   └── trino/etc/               # Trino single-node config
│
├── landing/                     # raw source drops (gitignored — see docs/STATUS.md)
│   ├── nppes/  doctors_clinicians/  open_payments/
│
├── schemas/                     # cross-language JSON contracts
│   ├── pointer-message.schema.json
│   └── dataset-id.values.json
│
├── services/                    # Java 21 / Spring Boot 3  +  React UI
│   ├── producer-svc/            #   drop-watcher → MinIO upload → Kafka pointer
│   ├── control-plane-api/       #   WebFlux REST surface for the UI
│   ├── lakehouse-audit-java/    #   shared audit lib (Java sibling of the Scala one)
│   └── pipeline-status-ui/      #   React 18 + Vite + MUI control plane
│
└── spark-apps/                  # Spark 3.5.1 / Scala 2.13 (sbt multi-project)
    ├── build.sbt  project/      #   parent build + Dependencies.scala
    ├── lakehouse-common/        #   shared lib: Spark/Iceberg/envelope/audit/config
    ├── bronze-ingestor/         #   Kafka pointer → bronze.* (CoW append)
    ├── silver-fhir-practitioner/            # Bronze → silver.fhir_practitioner
    ├── silver-fhir-organization/            #          silver.fhir_organization
    ├── silver-fhir-location/                #          silver.fhir_location
    ├── silver-fhir-practitioner-role/       #          silver.fhir_practitioner_role
    ├── silver-fhir-endpoint/                #          silver.fhir_endpoint
    ├── silver-fhir-healthcare-service/      #          silver.fhir_healthcare_service
    ├── silver-fhir-payment-notice/          #          silver.fhir_payment_notice
    ├── gold-provider-360/                       # Silver → gold.provider_360
    ├── gold-payment-summary-by-provider-year/   #          gold.payment_summary_by_provider_year
    ├── gold-provider-density-by-county-specialty/ #        gold.provider_density_by_county_specialty
    ├── gold-payment-velocity-timeseries/        #          gold.payment_velocity_timeseries
    ├── gold-provider-ml-features/               #          gold.provider_ml_features
    └── maintenance-job/         #   Iceberg compaction / rewrite / expire (+ cron sidecar)
```

Each `spark-apps/*` job and each `services/*` app is **its own container**; the
Silver layer is **normalized** (one Iceberg table per FHIR resource) and the
Gold layer is **denormalized** marts. See `docs/STATUS.md` for the current build
state and `docs/03-fhir-silver-INDEX.md` for which spec doc owns each Silver
table.

## Build matrix

Every module builds independently; the CI step that owns it is named after the
module (see `bitbucket-pipelines.yml`).

| Module | Language | Build tool | Image / Dockerfile |
| --- | --- | --- | --- |
| `services/producer-svc` | Java 21 (Spring Boot 3) | Maven (`mvn -B verify`) | `services/producer-svc/Dockerfile` |
| `services/control-plane-api` | Java 21 (Spring Boot 3 WebFlux) | Maven (`mvn -B verify`) | `services/control-plane-api/Dockerfile` |
| `services/lakehouse-audit-java` | Java 21 (library) | Maven (`mvn -B verify`) | — (installed to `~/.m2`, no image) |
| `services/pipeline-status-ui` | React 18 / JS (Vite 5) | npm (`ci`+`lint`+`build`) | `services/pipeline-status-ui/Dockerfile` |
| `spark-apps/lakehouse-common` | Scala 2.13 (library) | sbt (`test`) | — (shared lib, no image) |
| `spark-apps/bronze-ingestor` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/bronze-ingestor/Dockerfile` |
| `spark-apps/silver-fhir-practitioner` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-practitioner/Dockerfile` |
| `spark-apps/silver-fhir-organization` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-organization/Dockerfile` |
| `spark-apps/silver-fhir-location` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-location/Dockerfile` |
| `spark-apps/silver-fhir-practitioner-role` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-practitioner-role/Dockerfile` |
| `spark-apps/silver-fhir-endpoint` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-endpoint/Dockerfile` |
| `spark-apps/silver-fhir-healthcare-service` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-healthcare-service/Dockerfile` |
| `spark-apps/silver-fhir-payment-notice` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/silver-fhir-payment-notice/Dockerfile` |
| `spark-apps/gold-provider-360` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/gold-provider-360/Dockerfile` |
| `spark-apps/gold-payment-summary-by-provider-year` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/gold-payment-summary-by-provider-year/Dockerfile` |
| `spark-apps/gold-provider-density-by-county-specialty` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/gold-provider-density-by-county-specialty/Dockerfile` |
| `spark-apps/gold-payment-velocity-timeseries` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/gold-payment-velocity-timeseries/Dockerfile` |
| `spark-apps/gold-provider-ml-features` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `spark-apps/gold-provider-ml-features/Dockerfile` |
| `spark-apps/maintenance-job` | Scala 2.13 / Spark 3.5.1 | sbt (`test`+`assembly`) | `Dockerfile` + `Dockerfile.cron` (scheduler) |

> **Shared-library fan-out:** `lakehouse-common` (Scala) and `lakehouse-audit-java`
> (Java) are depended on by their respective siblings. CI path-scoping only
> rebuilds the library's own step on a change, **not** the dependents — run the
> `release-all` custom pipeline before merging a change to either shared lib.

## Profiles

`docker-compose.yml` gates services behind Compose **profiles** so you can boot
just the slice you need instead of the whole stack. Combine `--profile` flags
(repeat the flag, one per profile):

```bash
# Infra only (MinIO, Postgres, Kafka, Trino, Spark) — good for iterating on a job:
docker compose --profile infra up -d

# Infra + ingestion path (producer-svc + bronze-ingestor):
docker compose --profile infra --profile ingestion up -d

# A fuller demo: infra + ingestion + Silver transformers + UI:
docker compose --profile infra --profile ingestion --profile silver --profile ui up -d

# Everything:
docker compose --profile infra --profile ingestion --profile silver --profile gold --profile ui --profile ops up -d
```

| Profile | Brings up |
| --- | --- |
| `infra` | MinIO (+ init), Postgres, Kafka (+ Zookeeper, init, UI), Spark master/worker/history, Trino |
| `ingestion` | `producer-svc`, `bronze-ingestor` |
| `silver` | the seven `silver-fhir-*` transformers |
| `gold` | the five `gold-*` marts |
| `ui` | `control-plane-api` + `pipeline-status-ui` |
| `ops` | `maintenance-job` (compaction / expiry, on a schedule) |

The `Makefile` targets wrap the common combinations — `make up` brings up the
default working set; see `make help` (or the table below) for the rest. Profile
names are the source of truth in `docker-compose.yml`; if a service does not
appear, check that its profile is enabled.

## Repo conventions

- **Monorepo, many containers.** One repo, but every `services/*` app and every
  `spark-apps/*` job ships as its own image. There is no shared runtime — only
  shared *libraries* (`lakehouse-common` in Scala, `lakehouse-audit-java` in
  Java) and shared *contracts* (`schemas/`).
- **Path-triggered CI.** A push only builds the modules it touched
  (`bitbucket-pipelines.yml` guards every step with `changesets.includePaths`).
  Touching a shared library does **not** auto-rebuild dependents — run the
  `release-all` pipeline for those PRs.
- **Build entry points are uniform.** Java → `mvn -B verify`; Scala →
  `sbt <project>/test <project>/assembly`; UI → `npm ci && npm run lint && npm run build`.
- **Naming.** sbt sub-project name, folder name, container name, and CI step
  name all match (e.g. `gold-provider-360` everywhere). Main classes follow
  `com.hilabs.lakehouse.<layer>.<PascalModule>.Main`.
- **Specs before code.** `docs/` is authoritative. Silver mappings come from
  `docs/03-fhir-silver-{1,2,3}-*.md` (indexed by `docs/03-fhir-silver-INDEX.md`);
  Gold marts from `docs/02-design-2-gold-use-cases.md`. The `*-OBSOLETE.md` docs
  and the pre-FHIR Silver section of the comprehensive doc are superseded.
- **All audit logging goes to Postgres** (`audit_log` DB), via the two audit
  libraries above, so the control-plane UI sees one unified trail.
- **Line endings + binaries** are enforced by `.gitattributes` (LF for text,
  binary for `*.woff2`/`*.wasm`/`*.zip`/`*.jar`, vendored/generated excluded
  from language stats).
- **Ownership** is declared in `CODEOWNERS` — currently a single default owner
  with per-area stubs ready to reassign.

## Day-to-day commands

| Command                       | What it does                                                   |
| ----------------------------- | -------------------------------------------------------------- |
| `make up`                     | Bring up the stack                                             |
| `make down`                   | Stop the stack (volumes preserved)                             |
| `make nuke`                   | Stop and wipe every volume — destroys the warehouse            |
| `make ps`                     | Show service status                                            |
| `make logs`                   | Tail logs for all services                                     |
| `make logs-producer-svc`      | Tail one service                                               |
| `make init-data`              | Copy a sample CSV into `landing/incoming/`                     |
| `make psql`                   | Open `psql` against the `control_plane` DB                     |
| `make psql PG_DB=iceberg_catalog` | Same, but against the Iceberg catalog DB                   |
| `make trino-cli`              | Open the Trino CLI in the `lakehouse.bronze` schema            |
| `make kafka-topics`           | List Kafka topics                                              |
| `make kafka-console TOPIC=ingest.events.dac` | Tail a topic from the beginning                |

## Further reading

- **[`docs/STATUS.md`](docs/STATUS.md)** — living build checkpoint, locked
  decisions, and how to resume the build.
- **[`docs/03-fhir-silver-INDEX.md`](docs/03-fhir-silver-INDEX.md)** — Silver
  front door: each FHIR table → its authoritative spec doc + materialization order.
- `docs/02-comprehensive-design-doc.md` — full design (note: its pre-FHIR Silver
  section is obsolete; use the FHIR index above for Silver).
- `docs/02-design-2-gold-use-cases.md` — gold-layer SQL contracts (the 5 marts)
- `docs/02-design-3-control-plane-backend-api.md` — REST API surface
- `docs/02-design-4-streaming-orchestration.md` — Structured Streaming plumbing
- `docs/02-design-5-iceberg-ops-policy.md` — compaction / expiration policy
- `docs/00-ui-design-proposal.md` — control-plane UI / DAG design
