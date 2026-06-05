# bronze-ingestor

Spark Structured Streaming application that consumes pointer-message envelopes
from Kafka (`ingest.events.*`), downloads the referenced file from MinIO, and
lands it in the `lakehouse.bronze.*` Iceberg tables.

## Pipeline

```
ingest.events.nppes        --|
ingest.events.dac          --|--> bronze-ingestor (Spark) --> Iceberg bronze.*
ingest.events.openpayments --|
```

Each pointer envelope (see `lakehouse.common.IngestEvent`) carries:

* `dataset_id` - routing key into `BronzeWriter.routineFor`
* `s3_path` - MinIO URI of the raw file (CSV or zip-of-CSV)
* `format` - `csv` | `zip` | `csv_in_zip`
* `primary_file_in_zip` - which entry to pluck out of a zip bundle
* `ingest_mode` - `full_snapshot` | `delta` | `append`
* `checksum_md5` - optional integrity check
* `event_ts`, `dataset_version` - propagated into the bronze envelope columns

## Modules

| File | Purpose |
|------|---------|
| `BronzeIngestorApp.scala` | Streaming entry point. Wires Kafka source + `foreachBatch`. |
| `BronzeConfig.scala` | pureconfig bridge for the `bronze {}` block. |
| `BronzeWriter.scala` | `dataset_id` -> `BronzeRoutine` factory; reads CSV, decorates, writes. |
| `BronzeTables.scala` | Idempotent `CREATE TABLE` DDL builder per dataset. |
| `schemas/*.scala` | Header-file-driven `StructType` per dataset family. |
| `schemas/SchemaLoader.scala` | CSV header parsing + column sanitisation. |
| `schemas/SchemaRegistry.scala` | `DatasetId` -> `(table, schema, partitionCol)` map. |
| `resources/application.conf` | `bronze {}` HOCON overlay on top of lakehouse-common defaults. |
| `resources/logback.xml` | JSON-line logger for ELK/Loki ingest. |
| `resources/schemas/*.fileheader.csv` | Cached CMS header sidecars - drive `StructType`. |

## Write modes

| `ingest_mode` | Iceberg semantics | Partitioning |
|---------------|------------------|-------------|
| `full_snapshot` | `overwrite` w/ dynamic partition mode | `days(_ingest_ts)` |
| `delta`         | `append` | `days(_src_event_ts)` |
| `append`        | `append` | `program_year, days(_ingest_ts)` (Open Payments) |

## Build & run

```bash
# from spark-apps/
sbt "project bronze-ingestor" assembly

# docker
docker build -f bronze-ingestor/Dockerfile -t hilabs/bronze-ingestor:dev .
docker run --rm --network lakehouse-net hilabs/bronze-ingestor:dev
```

## Testing

```bash
sbt "project bronze-ingestor" test
```

`BronzeWriterSpec` exercises schema loading, registry coverage, DDL builder,
envelope wiring, and the routine factory without booting SparkSession.

## Configuration

Defaults are loaded from `application.conf`. The escape hatches:

| Env var | Default | Effect |
|--------|--------|--------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka cluster |
| `MINIO_ENDPOINT`          | `http://minio:9000` | MinIO URL |
| `MINIO_ACCESS_KEY`        | `minio` | MinIO user |
| `MINIO_SECRET_KEY`        | `minio12345` | MinIO secret |
| `ICEBERG_JDBC_URL`        | `jdbc:postgresql://postgres:5432/iceberg_catalog` | Catalog backing |
| `BRONZE_KAFKA_TOPIC_PATTERN` | `ingest.events\\..*` | Subscription regex |
| `BRONZE_TRIGGER_INTERVAL` | `30 seconds` | Spark trigger |
| `BRONZE_MAX_OFFSETS_PER_TRIGGER` | `50` | Pointer events per batch |
| `BRONZE_STARTING_OFFSETS` | `latest` | Kafka starting offset policy |
