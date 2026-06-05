# silver-fhir-location

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_location` (FHIR R4 / **US Core Location**) from NPPES
practice-location Bronze rows, merged with DAC location rows.

Authoritative spec: `docs/03-fhir-silver-1-nppes-to-fhir.md`
§"silver.fhir_location", enriched per `docs/03-fhir-silver-2-dac-to-fhir.md`
§"New / merged silver.fhir_location rows from DAC". Front door:
`docs/03-fhir-silver-INDEX.md`.

## What it does

```
bronze.nppes_* ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR Location   (Mapping.project)
     validate (FhirValidation)        → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_location  ON id   (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

Streaming wiring, validation split, DLQ routing, MERGE, and audit rows are
inherited from `com.hilabs.lakehouse.common.fhir.SilverTransform`; this module
supplies only the resource bindings + Bronze→FHIR column expressions.

**Materialization order:** depends on `silver-fhir-organization` for
`managingOrganization`; run after Organization. Its output is consumed by
`silver-fhir-practitioner-role`.

## Build & run

```bash
sbt "silver-fhir-location/test"
sbt "silver-fhir-location/assembly"        # -> target/scala-2.13/silver-fhir-location-<version>.jar

docker build -f silver-fhir-location/Dockerfile -t hilabs/silver-fhir-location:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirLocation.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.
