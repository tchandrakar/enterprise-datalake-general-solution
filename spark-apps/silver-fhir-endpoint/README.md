# silver-fhir-endpoint

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_endpoint` (FHIR R4 / **US Core Endpoint**) from
`bronze.nppes_endpoint` — one FHIR `Endpoint` row per Bronze row (1:1).

Authoritative spec: `docs/03-fhir-silver-1-nppes-to-fhir.md`
§"silver.fhir_endpoint" (CREATE TABLE DDL, Bronze→FHIR column map, MERGE body)
and `docs/03-fhir-silver-INDEX.md` (materialization order + identifier systems).

## What it does

```
bronze.nppes_endpoint ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR Endpoint  (Mapping.project)
     validate (FhirValidation)        → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_endpoint  ON id   (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

All of the wiring (incremental `readStream` with
`stream-from-timestamp` / `streaming-skip-overwrite-snapshots`, `foreachBatch`,
validation split, DLQ routing, MERGE, and the audit rows) is inherited from
`com.hilabs.lakehouse.common.fhir.SilverTransform`. This module supplies only the
resource bindings + the Bronze→FHIR column expressions.

### Key mapping decisions (from the doc)

| FHIR path | Source |
|---|---|
| `id` | `nppes-ep-<NPI>-<seq>` (seq = deterministic per-NPI ordinal by hash of URL+type) |
| `identifier[0]` | NPI (`http://hl7.org/fhir/sid/us-npi`, use=official) |
| `connectionType.code` | `Endpoint Type` → DIRECT→direct-project, SOAP→hl7-fhir-msg, FHIR/REST→hl7-fhir-rest, CONNECT→ihe-xcpd (raw type kept on `extension`) |
| `status` | `active` (off + `period.end` on deactivation) |
| `address` | the endpoint URL |
| `managingOrganization` | `Organization/<NPI>` + us-npi identifier + affiliation LBN display |
| `payloadType[0]` | `Content Type` (IHE OID system) + `Content Description` text |
| `payloadMimeType` | derived: CCDA→xml, FHIR→fhir+json/xml |
| `extension[]` | affiliation flag/address, use/content descriptions, raw endpoint type — nothing dropped silently |
| `_hash_natural_key` | `sha256(NPI : URL : endpointType)` |

### Cross-resource TODOs

- `managingOrganization` defaults to `Organization/<NPI>`; the doc allows
  `Practitioner/<NPI>` for Entity-Type-1 NPIs, but `nppes_endpoint` carries no
  entity type. Marked `// TODO(cross-ref)` — a downstream gold step can repoint
  the Type-1 minority once the practitioner set is resolved.
- NPPES record-level deactivation lives on `nppes_npi`, not the endpoint sidecar,
  so the tombstone path is plumbed but stays `false` here.

## Build & run

```bash
# Unit tests (schema + mapping; local SparkSession, no cluster):
sbt test

# Fat-jar:
sbt assembly        # -> target/scala-2.13/silver-fhir-endpoint-<version>.jar

# Container (build context = spark-apps/):
docker build -f silver-fhir-endpoint/Dockerfile -t hilabs/silver-fhir-endpoint:dev .
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirEndpoint.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.

## Build layout note

This is a brand-new, **self-contained** sub-project. Its `build.sbt` defines
`lakehouse-common` locally from the sibling sources (with the dependency set
mirrored from `spark-apps/project/Dependencies.scala`) so it builds in isolation
without loading the parent aggregate. The integration phase folds this module
into the parent `spark-apps/build.sbt` and docker-compose; until then nothing
outside this directory is edited.
