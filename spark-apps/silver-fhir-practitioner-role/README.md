# silver-fhir-practitioner-role

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_practitioner_role` (FHIR R4 / **US Core
PractitionerRole**) — the join resource binding a Practitioner to an
Organization / Location / HealthcareService with a NUCC taxonomy.

Authoritative spec: `docs/03-fhir-silver-1-nppes-to-fhir.md`
§"silver.fhir_practitioner_role", enriched per
`docs/03-fhir-silver-2-dac-to-fhir.md` §"Enrichment to
silver.fhir_practitioner_role". Front door: `docs/03-fhir-silver-INDEX.md`.

## What it does

```
bronze.nppes_* / silver refs ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR PractitionerRole   (Mapping.project)
     validate (FhirValidation)                → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_practitioner_role  ON id   (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

Streaming wiring, validation split, DLQ routing, MERGE, and audit rows are
inherited from `com.hilabs.lakehouse.common.fhir.SilverTransform`; this module
supplies only the resource bindings + Bronze→FHIR column expressions.

**Materialization order:** the most downstream Silver resource — depends on
**Practitioner + Organization + Location + HealthcareService**. Run it last
among the silver-fhir-* set so its referenced resources exist.

## Build & run

```bash
sbt "silver-fhir-practitioner-role/test"
sbt "silver-fhir-practitioner-role/assembly"   # -> target/scala-2.13/silver-fhir-practitioner-role-<version>.jar

docker build -f silver-fhir-practitioner-role/Dockerfile -t hilabs/silver-fhir-practitioner-role:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirPractitionerRole.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.
