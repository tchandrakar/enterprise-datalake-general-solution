# gold-provider-density-by-county-specialty

Standalone Spark Structured Streaming job that materialises the
`lakehouse.gold.provider_density_by_county_specialty` **denormalized mart** —
provider supply density at `county × specialty` grain, for "where are the
shortages?" workforce / network-adequacy analytics and the exec "shortage map".

Authoritative spec: `docs/02-design-2-gold-use-cases.md`
§"gold.provider_density_by_county_specialty" (CREATE TABLE DDL + MERGE body).
Refresh cadence is deliberately coarser (micro-batch ~15 min) to limit
small-file churn — density numbers are not sub-minute-sensitive.

## What it does

```
silver.fhir_* + county dim ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     count distinct providers per (county, specialty)     (Transform)
     MERGE INTO lakehouse.gold.provider_density_by_county_specialty  ON (county, specialty)
     emit audit.batch_history + audit.merge_metrics
```

Exercises joining streaming Silver against a static reference county dimension.
Streaming/MERGE/audit scaffolding comes from `lakehouse-common`.

## Build & run

```bash
sbt "gold-provider-density-by-county-specialty/test"
sbt "gold-provider-density-by-county-specialty/assembly"

docker build -f gold-provider-density-by-county-specialty/Dockerfile \
             -t hilabs/gold-provider-density-by-county-specialty:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.gold.GoldProviderDensityByCountySpecialty.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `GOLD_TRIGGER`.
