# gold-provider-ml-features

Standalone Spark job that materialises the `lakehouse.gold.provider_ml_features`
**ML feature store** — a point-in-time, partitioned, **CoW snapshot** table (the
textbook feature-store pattern) proving Gold serves the data-scientist persona,
not just BI dashboards.

Authoritative spec: `docs/02-design-2-gold-use-cases.md`
§"gold.provider_ml_features" (CREATE TABLE DDL + INSERT/build body).

## What it does

```
silver.* + gold.provider_360 + gold.payment_summary_by_provider_year
        + gold.provider_density_by_county_specialty ──►
   build per-provider feature row (incl. peer-relative features)   (Transform)
   write a point-in-time partition to lakehouse.gold.provider_ml_features   (CoW)
   emit audit.batch_history + audit.merge_metrics
```

Unlike the other marts this is a **copy-on-write, point-in-time snapshot** (not a
MoR upsert): each run writes an immutable feature partition. It implicitly tests
cross-Gold joins (consumes `provider_360` + density + payment summaries).
Scaffolding comes from `lakehouse-common`.

## Build & run

```bash
sbt "gold-provider-ml-features/test"
sbt "gold-provider-ml-features/assembly"

docker build -f gold-provider-ml-features/Dockerfile \
             -t hilabs/gold-provider-ml-features:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.gold.GoldProviderMlFeatures.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `GOLD_TRIGGER`.
