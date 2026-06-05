# silver-fhir-payment-notice

Standalone Spark Structured Streaming service that materialises
`lakehouse.silver.fhir_payment_notice` from the Open Payments general-payments
Bronze table — one row per CMS Open Payments `Record_ID`, modelled on a **custom
`SunshineActPayment` profile** that extends FHIR R4 `PaymentNotice`.

Authoritative spec: `docs/03-fhir-silver-3-openpayments-to-fhir.md`
§"Target table: silver.fhir_payment_notice" and §"New profile:
SunshineActPayment" (profile URI
`http://cms.gov/sunshine-act/StructureDefinition/sunshine-act-payment`). Front
door: `docs/03-fhir-silver-INDEX.md`.

## What it does

```
bronze.openpayments_* ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     project Bronze → FHIR PaymentNotice (SunshineActPayment)   (Mapping.project)
     UPSERT manufacturer/GPO → silver.fhir_organization         (cross-resource side-write)
     validate (FhirValidation)                                  → failures → audit.dlq_events + silver.fhir_dead_letters
     MERGE INTO lakehouse.silver.fhir_payment_notice  ON id     (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

Streaming wiring, validation split, DLQ routing, MERGE, and audit rows are
inherited from `com.hilabs.lakehouse.common.fhir.SilverTransform`; this module
supplies the resource bindings, the Bronze→FHIR column expressions, **and** the
manufacturer-Organization upsert.

**Materialization order:** depends on **Practitioner + Organization**, and it
also **upserts manufacturer Organizations** into `silver.fhir_organization`.
Run after Practitioner and Organization are established.

## Build & run

```bash
sbt "silver-fhir-payment-notice/test"
sbt "silver-fhir-payment-notice/assembly"  # -> target/scala-2.13/silver-fhir-payment-notice-<version>.jar

docker build -f silver-fhir-payment-notice/Dockerfile -t hilabs/silver-fhir-payment-notice:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.silver.SilverFhirPaymentNotice.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `SILVER_MAX_FILES`,
`SILVER_TRIGGER`.
