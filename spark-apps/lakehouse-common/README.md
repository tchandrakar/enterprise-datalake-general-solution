# lakehouse-common

Shared Scala 2.13 library for the HiLabs Datalake POC. Every Spark Structured
Streaming app (bronze-ingestor, silver-transformer, gold-transformer,
maintenance-job) depends on this module.

## What's inside

| File                  | Purpose                                                                                  |
|-----------------------|------------------------------------------------------------------------------------------|
| `Config.scala`        | pureconfig HOCON loader with env-var overrides for Kafka / MinIO / Iceberg JDBC catalog. |
| `Spark.scala`         | `buildSparkSession` wired for Iceberg JDBC catalog + S3A/MinIO + Kryo.                   |
| `IcebergCatalog.scala`| Namespace helpers (`ensureNamespace`, `qualifyTable`, `tableExists`).                    |
| `EnvelopeColumns.scala`| Bronze + Silver envelope columns; `addBronzeEnvelope`, `addSilverEnvelope`.             |
| `IngestEvent.scala`   | Pointer-message envelope case class, Circe codecs, JSON Schema validator hook.           |
| `DatasetId.scala`     | Sealed trait + case objects for every dataset the lakehouse ingests; `parse(String)`.    |
| `S3Io.scala`          | Download s3a -> local /tmp, unzip primary file, MD5 checksum verify.                     |
| `CsvReader.scala`     | NPPES-safe CSV reader; JSON-Schema -> Spark StructType converter.                        |
| `MergeHelpers.scala`  | Build `MERGE INTO` SQL from a small `MergeSpec` ADT.                                     |
| `Checkpoints.scala`   | Checkpoint root resolver (`s3a://warehouse/_checkpoints/<app>/<sink>`).                  |
| `Metrics.scala`       | `StreamingQueryListener` + JMX MBean + in-memory ring buffer for control-plane-api.      |

## Building

From `spark-apps/`:

```bash
sbt lakehouse-common/compile
sbt lakehouse-common/test
```

## Conventions

- All public Spark helpers take `SparkSession` and `Config.AppConfig`
  explicitly - no hidden globals.
- Envelope column names are `private[common]` constants - never hand-written
  in app code, always referenced from `EnvelopeColumns.Bronze.*` /
  `EnvelopeColumns.Silver.*`.
- New datasets MUST be added to `DatasetId.scala` first; bronze-ingestor
  refuses unknown `dataset_id`s.
