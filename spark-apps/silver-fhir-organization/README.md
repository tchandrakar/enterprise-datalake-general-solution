# silver-fhir-organization

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_organization` (FHIR R4 / **US Core Organization**) from
NPPES Entity-Type-2 Bronze rows, enriched by DAC (group-level) and topped up by
Open Payments (manufacturer/GPO organizations).

Authoritative spec: `docs/03-fhir-silver-1-nppes-to-fhir.md`
§"silver.fhir_organization", enriched per `docs/03-fhir-silver-2-dac-to-fhir.md`
§"Enrichment / creation: silver.fhir_organization (Group-level)" and
`docs/03-fhir-silver-3-openpayments-to-fhir.md` §"Manufacturer Organization
rows". Front door: `docs/03-fhir-silver-INDEX.md`.

## What it does

```
bronze.nppes_* ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR Organization   (Mapping.project)
     validate (FhirValidation)            → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_organization  ON id   (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

Streaming wiring, validation split, DLQ routing, MERGE, and audit rows are
inherited from `com.hilabs.lakehouse.common.fhir.SilverTransform`; this module
supplies only the resource bindings + Bronze→FHIR column expressions.

**Materialization order:** no FHIR dependencies — must run **early**, because
`silver-fhir-endpoint`, `-location`, `-healthcare-service`, `-practitioner-role`,
and `-payment-notice` all reference Organization (and `-payment-notice` also
**upserts** manufacturer Organizations).

## Build & run

```bash
sbt "silver-fhir-organization/test"
sbt "silver-fhir-organization/assembly"    # -> target/scala-2.13/silver-fhir-organization-<version>.jar

docker build -f silver-fhir-organization/Dockerfile -t hilabs/silver-fhir-organization:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirOrganization.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.
