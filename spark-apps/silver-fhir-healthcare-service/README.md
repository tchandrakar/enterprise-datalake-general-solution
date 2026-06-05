# silver-fhir-healthcare-service

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_healthcare_service` (FHIR R4 / **US Core
HealthcareService**) from the DAC National Downloadable File — the services a
provider/organization offers at a location.

Authoritative spec: `docs/03-fhir-silver-2-dac-to-fhir.md`
§"New: silver.fhir_healthcare_service". Front door:
`docs/03-fhir-silver-INDEX.md`.

## What it does

```
bronze.dac_* ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR HealthcareService   (Mapping.project)
     validate (FhirValidation)                 → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_healthcare_service  ON id   (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

Streaming wiring, validation split, DLQ routing, MERGE, and audit rows are
inherited from `com.hilabs.lakehouse.common.fhir.SilverTransform`; this module
supplies only the resource bindings + Bronze→FHIR column expressions.

**Materialization order:** depends on `silver-fhir-organization`; run after
Organization. Its output is referenced by `silver-fhir-practitioner-role`.

## Build & run

```bash
sbt "silver-fhir-healthcare-service/test"
sbt "silver-fhir-healthcare-service/assembly"  # -> target/scala-2.13/silver-fhir-healthcare-service-<version>.jar

docker build -f silver-fhir-healthcare-service/Dockerfile -t hilabs/silver-fhir-healthcare-service:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirHealthcareService.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.
