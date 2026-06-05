# silver-fhir-practitioner

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_practitioner` (FHIR R4 / **US Core Practitioner**) from
the NPPES Bronze tables, then enriched by DAC — one FHIR `Practitioner` per
Entity-Type-1 NPI.

Authoritative spec: `docs/03-fhir-silver-1-nppes-to-fhir.md`
§"silver.fhir_practitioner" (CREATE TABLE DDL, Bronze→FHIR map, MERGE body),
enriched per `docs/03-fhir-silver-2-dac-to-fhir.md`
§"Enrichment to silver.fhir_practitioner". Front door:
`docs/03-fhir-silver-INDEX.md`.

## What it does

```
bronze.nppes_* ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR Practitioner   (Mapping.project)
     validate (FhirValidation)            → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_practitioner  ON id   (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

The streaming wiring, validation split, DLQ routing, MERGE, and audit rows are
inherited from `com.hilabs.lakehouse.common.fhir.SilverTransform`; this module
supplies only the resource bindings + Bronze→FHIR column expressions.

**Materialization order:** no FHIR dependencies — can run early. Its output is a
dependency of `silver-fhir-practitioner-role` and `silver-fhir-payment-notice`.

## Build & run

```bash
sbt "silver-fhir-practitioner/test"        # unit tests (schema + mapping; local SparkSession)
sbt "silver-fhir-practitioner/assembly"    # -> target/scala-2.13/silver-fhir-practitioner-<version>.jar

# Container (build context = spark-apps/, so the sibling lakehouse-common is visible):
docker build -f silver-fhir-practitioner/Dockerfile -t hilabs/silver-fhir-practitioner:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirPractitioner.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.
