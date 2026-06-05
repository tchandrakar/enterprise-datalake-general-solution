# gold-provider-360

Standalone Spark Structured Streaming job that materialises the
`lakehouse.gold.provider_360` **denormalized mart** — one wide row per NPI
joining identity, taxonomy, primary location, and headline payment rollups.
Powers the UI data-browse / provider-search experience.

Authoritative spec: `docs/02-design-2-gold-use-cases.md` §"gold.provider_360"
(CREATE TABLE DDL + MERGE body).

## What it does

```
silver.fhir_* ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     build wide provider row from Silver FHIR resources   (Transform)
     MERGE INTO lakehouse.gold.provider_360  ON npi        (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

Source Silver tables: `silver.fhir_practitioner`, `silver.fhir_organization`,
`silver.fhir_location`, `silver.fhir_practitioner_role` (+ payment rollups). The
streaming/MERGE/audit scaffolding comes from `lakehouse-common`
(`MergeHelpers`, audit, Spark/Iceberg helpers); this module supplies the join +
projection logic.

## Build & run

```bash
sbt "gold-provider-360/test"
sbt "gold-provider-360/assembly"   # -> target/scala-2.13/gold-provider-360-<version>.jar

# Container (build context = spark-apps/, so the sibling lakehouse-common is visible):
docker build -f gold-provider-360/Dockerfile -t hilabs/gold-provider-360:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.gold.GoldProvider360.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `GOLD_TRIGGER`.
