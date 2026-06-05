# gold-payment-velocity-timeseries

Standalone Spark Structured Streaming job that materialises the
`lakehouse.gold.payment_velocity_timeseries` **denormalized mart** — a
time-series of payment velocity per provider (rolling-window totals + z-scores)
that justifies streaming over batch and pairs with the UI's Highcharts widgets.

Authoritative spec: `docs/02-design-2-gold-use-cases.md`
§"gold.payment_velocity_timeseries" (CREATE TABLE DDL + MERGE body).

## What it does

```
silver.fhir_payment_notice ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     compute rolling-window totals + z-score per (npi, date)   (Transform)
     MERGE INTO lakehouse.gold.payment_velocity_timeseries     (MoR, merge-on-read)
     emit audit.batch_history + audit.merge_metrics
```

The rolling-window / z-score logic is the point of this mart — it demonstrates
why Iceberg + Structured Streaming was chosen. Streaming/MERGE/audit scaffolding
comes from `lakehouse-common`.

## Build & run

```bash
sbt "gold-payment-velocity-timeseries/test"
sbt "gold-payment-velocity-timeseries/assembly"

docker build -f gold-payment-velocity-timeseries/Dockerfile \
             -t hilabs/gold-payment-velocity-timeseries:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.gold.GoldPaymentVelocityTimeseries.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `GOLD_TRIGGER`.
