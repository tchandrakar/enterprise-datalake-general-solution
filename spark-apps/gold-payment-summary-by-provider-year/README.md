# gold-payment-summary-by-provider-year

Standalone Spark Structured Streaming job that materialises the
`lakehouse.gold.payment_summary_by_provider_year` **denormalized mart** — Open
Payments aggregated to `(npi, program_year)` grain (totals, counts, top
manufacturer, by nature-of-payment). The headline analytic mart ("top paid
cardiologists in TX").

Authoritative spec: `docs/02-design-2-gold-use-cases.md`
§"gold.payment_summary_by_provider_year" (CREATE TABLE DDL + MERGE body).

## What it does

```
silver.fhir_payment_notice (+ provider_360) ──(Iceberg incremental snapshot stream)──►
   foreachBatch:
     aggregate payments to (npi, program_year)            (Transform)
     MERGE INTO lakehouse.gold.payment_summary_by_provider_year  ON (npi, program_year)
     emit audit.batch_history + audit.merge_metrics
```

Source: `silver.fhir_payment_notice`, joined back to `gold.provider_360` for
provider attributes. Streaming/MERGE/audit scaffolding comes from
`lakehouse-common`.

## Build & run

```bash
sbt "gold-payment-summary-by-provider-year/test"
sbt "gold-payment-summary-by-provider-year/assembly"

docker build -f gold-payment-summary-by-provider-year/Dockerfile \
             -t hilabs/gold-payment-summary-by-provider-year:dev ./spark-apps
```

Main class: `com.hilabs.lakehouse.gold.GoldPaymentSummaryByProviderYear.Main`.

Runtime config flows in via env (see `lakehouse-common` Config + Spark + audit):
`MINIO_*`, `ICEBERG_JDBC_*`, `AUDIT_JDBC_*`, `STREAM_FROM_TS`, `GOLD_TRIGGER`.
