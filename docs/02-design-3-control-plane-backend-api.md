# control-plane-backend-api

# Lakehouse Control-Plane API Design

## Service name & module layout

**Service name:** `lakehouse-control-plane`

**Maven multi-module layout:**

```
lakehouse-control-plane/
├── pom.xml                                    (parent, packaging=pom)
├── control-plane-api/                         (the deployable Spring Boot app)
│   ├── pom.xml
│   └── src/main/java/com/hilabs/lakehouse/controlplane/
│       ├── ControlPlaneApplication.java
│       ├── config/
│       │   ├── WebFluxConfig.java
│       │   ├── IcebergCatalogConfig.java
│       │   ├── TrinoDataSourceConfig.java
│       │   ├── KafkaAdminConfig.java
│       │   ├── SparkRestConfig.java
│       │   ├── SseConfig.java                 (Sinks, backpressure)
│       │   └── OpenApiConfig.java
│       ├── controller/
│       │   ├── TopologyController.java
│       │   ├── PipelineStreamController.java  (SSE)
│       │   ├── TablesController.java
│       │   ├── QueryController.java
│       │   ├── JobsController.java
│       │   ├── IngestionController.java
│       │   ├── KafkaController.java
│       │   ├── SnapshotsController.java
│       │   ├── MetricsController.java
│       │   └── SettingsController.java
│       ├── service/
│       │   ├── topology/PipelineTopologyService.java
│       │   ├── topology/PipelineStatusAggregator.java
│       │   ├── catalog/IcebergCatalogService.java
│       │   ├── catalog/SchemaHistoryService.java
│       │   ├── query/TrinoQueryService.java
│       │   ├── query/QueryRegistry.java       (in-memory queryId -> handle)
│       │   ├── jobs/SparkJobLifecycleService.java
│       │   ├── jobs/CheckpointService.java
│       │   ├── ingest/PointerPublisherService.java
│       │   ├── ingest/LandingZoneScannerService.java
│       │   ├── kafka/KafkaTopicService.java
│       │   ├── kafka/KafkaPeekService.java
│       │   ├── logs/DriverLogTailService.java
│       │   └── metrics/MetricsService.java
│       ├── client/
│       │   ├── trino/TrinoJdbcClient.java
│       │   ├── trino/TrinoRestClient.java     (WebClient, /v1/query/{id})
│       │   ├── spark/SparkMasterRestClient.java
│       │   ├── spark/SparkAppRestClient.java  (driver UI /api/v1/applications/...)
│       │   ├── s3/S3Client.java               (AWS SDK v2 async)
│       │   └── kafka/KafkaAdminClientWrapper.java
│       ├── repository/
│       │   ├── jdbc/CatalogJdbcRepository.java (read iceberg_* tables in catalog DB)
│       │   ├── jdbc/PipelineStateRepository.java
│       │   ├── jdbc/QueryAuditRepository.java
│       │   └── jdbc/ReplayAuditRepository.java
│       ├── domain/                            (records, enums)
│       │   ├── topology/...
│       │   ├── tables/...
│       │   ├── jobs/...
│       │   ├── ingest/...
│       │   └── kafka/...
│       └── error/
│           ├── ControlPlaneException.java
│           └── GlobalExceptionHandler.java
├── control-plane-domain/                      (shared domain records/DTOs — no Spring deps)
│   └── pom.xml
├── control-plane-iceberg/                     (Iceberg catalog adapter, isolates iceberg-core deps)
│   └── pom.xml
└── control-plane-contracts/                   (pointer-message Avro/JSON schema + generated DTOs)
    └── pom.xml
```

Rationale: `control-plane-iceberg` is split so the Iceberg `iceberg-core` + Hadoop transitive deps don't bleed into the API service classpath conflicts. `control-plane-contracts` is shared with `producer-svc` (the Java drop-watcher) so the pointer-message envelope is single-sourced.

## Dependencies (Maven coordinates)

```xml
<properties>
    <java.version>21</java.version>
    <spring-boot.version>3.3.4</spring-boot.version>
    <iceberg.version>1.6.1</iceberg.version>
    <trino.version>458</trino.version>
    <kafka.version>3.7.1</kafka.version>
    <aws-sdk.version>2.27.21</aws-sdk.version>
    <springdoc.version>2.6.0</springdoc.version>
    <reactor.version>3.6.10</reactor.version>
</properties>

<!-- Spring Boot 3 / WebFlux -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-webflux</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-validation</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-security</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-jdbc</artifactId>
</dependency>

<!-- Iceberg Java API (catalog browse, snapshot history, schema) -->
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-core</artifactId>
    <version>${iceberg.version}</version>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-api</artifactId>
    <version>${iceberg.version}</version>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-jdbc</artifactId>
    <version>${iceberg.version}</version>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-aws</artifactId>
    <version>${iceberg.version}</version>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-aws-bundle</artifactId>
    <version>${iceberg.version}</version>
</dependency>

<!-- AWS SDK v2 (S3 for MinIO + landing zone) -->
<dependency>
    <groupId>software.amazon.awssdk</groupId>
    <artifactId>s3</artifactId>
    <version>${aws-sdk.version}</version>
</dependency>
<dependency>
    <groupId>software.amazon.awssdk</groupId>
    <artifactId>netty-nio-client</artifactId>
    <version>${aws-sdk.version}</version>
</dependency>

<!-- Postgres (Iceberg JDBC catalog + control-plane meta DB) -->
<dependency>
    <groupId>org.postgresql</groupId>
    <artifactId>postgresql</artifactId>
    <version>42.7.4</version>
</dependency>
<dependency>
    <groupId>com.zaxxer</groupId>
    <artifactId>HikariCP</artifactId>
</dependency>

<!-- Trino JDBC (query execution) -->
<dependency>
    <groupId>io.trino</groupId>
    <artifactId>trino-jdbc</artifactId>
    <version>${trino.version}</version>
</dependency>

<!-- Kafka admin + consumer (peek + lag) -->
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>${kafka.version}</version>
</dependency>
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>

<!-- Spark REST is plain HTTP -> WebClient (already in webflux) -->
<!-- No spark-core needed in control plane. -->

<!-- OpenAPI -->
<dependency>
    <groupId>org.springdoc</groupId>
    <artifactId>springdoc-openapi-starter-webflux-ui</artifactId>
    <version>${springdoc.version}</version>
</dependency>

<!-- Observability -->
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>

<!-- Utility -->
<dependency>
    <groupId>com.fasterxml.jackson.datatype</groupId>
    <artifactId>jackson-datatype-jsr310</artifactId>
</dependency>
<dependency>
    <groupId>org.mapstruct</groupId>
    <artifactId>mapstruct</artifactId>
    <version>1.6.2</version>
</dependency>

<!-- Test -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-test</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>io.projectreactor</groupId>
    <artifactId>reactor-test</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>postgresql</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>kafka</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>minio</artifactId>
    <scope>test</scope>
</dependency>
```

## REST endpoint catalog

All responses are `application/json` unless noted; all SSE endpoints are `text/event-stream`. All endpoints are reactive (`Mono<T>` / `Flux<T>`).

### Topology & status

| METHOD | PATH | Request body | Response shape | Description |
|---|---|---|---|---|
| GET | `/api/v1/pipeline/topology` | — | `TopologyResponse` | Static DAG: nodes + edges. Loaded from `topology.yaml` on startup. |
| GET | `/api/v1/pipeline/status` | — | `PipelineStatusResponse` | Snapshot: per-node health + last-batch + lag. |
| GET | `/api/v1/pipeline/nodes/{nodeId}` | — | `NodeDetailResponse` | Per-node full detail. |
| GET | `/api/v1/pipeline/nodes/{nodeId}/batches?limit=50` | — | `BatchListResponse` | Recent Spark microbatches. |
| GET | `/api/v1/pipeline/nodes/{nodeId}/errors?since=ISO8601&limit=100` | — | `ErrorListResponse` | Recent errors for node. |

```jsonc
// TopologyResponse
{
  "nodes": [
    { "id": "landing.incoming", "kind": "SOURCE",       "layer": null,     "label": "Landing zone (S3)" },
    { "id": "producer-svc",     "kind": "SERVICE",      "layer": null,     "label": "Producer service" },
    { "id": "kafka.nppes",      "kind": "KAFKA_TOPIC",  "layer": null,     "label": "ingest.events.nppes" },
    { "id": "kafka.dac",        "kind": "KAFKA_TOPIC",  "layer": null,     "label": "ingest.events.dac" },
    { "id": "kafka.op",         "kind": "KAFKA_TOPIC",  "layer": null,     "label": "ingest.events.openpayments" },
    { "id": "bronze.nppes_npi", "kind": "ICEBERG_TABLE","layer": "bronze", "label": "bronze.nppes_npi" },
    { "id": "job.bronze.nppes", "kind": "SPARK_JOB",    "layer": "bronze", "label": "bronze-nppes-loader" },
    { "id": "silver.provider",  "kind": "ICEBERG_TABLE","layer": "silver", "label": "silver.provider" },
    { "id": "job.silver.provider","kind":"SPARK_JOB",   "layer": "silver", "label": "silver-provider-builder" },
    { "id": "gold.provider_360","kind": "ICEBERG_TABLE","layer": "gold",   "label": "gold.provider_360" }
  ],
  "edges": [
    { "from": "landing.incoming", "to": "producer-svc",     "kind": "FILE_DROP" },
    { "from": "producer-svc",     "to": "kafka.nppes",      "kind": "POINTER_MSG" },
    { "from": "kafka.nppes",      "to": "job.bronze.nppes", "kind": "CONSUMES"   },
    { "from": "job.bronze.nppes", "to": "bronze.nppes_npi", "kind": "WRITES"     },
    { "from": "bronze.nppes_npi", "to": "job.silver.provider","kind":"ICEBERG_STREAM" },
    { "from": "job.silver.provider","to":"silver.provider", "kind": "WRITES"     }
  ],
  "generatedAt": "2026-06-04T11:23:00Z",
  "topologyVersion": "1.0.3"
}

// PipelineStatusResponse
{
  "asOf": "2026-06-04T11:23:05Z",
  "nodes": [
    {
      "id": "job.bronze.nppes",
      "health": "GREEN",           // GREEN | YELLOW | RED | UNKNOWN
      "state": "RUNNING",          // RUNNING | PAUSED | STOPPED | FAILED | STARTING
      "lastBatch": {
        "batchId": 8421,
        "endedAt": "2026-06-04T11:22:48Z",
        "durationMs": 4123,
        "inputRows": 41250,
        "outputRows": 41250
      },
      "lagSeconds": 12,
      "errorCountLast1h": 0,
      "sparkAppId": "app-20260604092101-0034",
      "sparkUiUrl": "http://spark-master:8080/proxy/app-20260604092101-0034/"
    },
    {
      "id": "bronze.nppes_npi",
      "health": "GREEN",
      "state": null,
      "rowCount": 9554321,
      "lastSnapshotId": 5739281937412938472,
      "lastSnapshotAt": "2026-06-04T11:22:48Z"
    }
  ]
}

// NodeDetailResponse (discriminated by node kind)
{
  "id": "job.bronze.nppes",
  "kind": "SPARK_JOB",
  "health": "GREEN",
  "state": "RUNNING",
  "config": {
    "appName": "bronze-nppes-loader",
    "mainClass": "com.hilabs.lakehouse.spark.bronze.NppesLoader",
    "jarPath": "s3a://warehouse-system/jars/bronze-nppes-loader-1.0.3.jar",
    "checkpointPath": "s3a://warehouse/checkpoints/bronze/nppes_npi/",
    "sourceTopic": "ingest.events.nppes",
    "sinkTable": "bronze.nppes_npi",
    "triggerIntervalMs": 30000
  },
  "runtime": {
    "sparkAppId": "app-20260604092101-0034",
    "driverHost": "10.0.4.21",
    "startedAt": "2026-06-04T09:21:01Z",
    "executors": 4,
    "totalCores": 16,
    "memoryPerExecutorMb": 4096
  },
  "metrics": {
    "inputRowsPerSec": 1372.4,
    "processedRowsPerSec": 1372.4,
    "batchDurationMsP50": 3800,
    "batchDurationMsP95": 6200,
    "lagSeconds": 12
  },
  "lastError": null
}

// BatchListResponse
{
  "nodeId": "job.bronze.nppes",
  "batches": [
    {
      "batchId": 8421,
      "startedAt": "2026-06-04T11:22:44Z",
      "endedAt":   "2026-06-04T11:22:48Z",
      "durationMs": 4123,
      "inputRows": 41250,
      "outputRows": 41250,
      "outputBytes": 18452112,
      "snapshotIdWritten": 5739281937412938472,
      "status": "OK"
    }
  ]
}

// ErrorListResponse
{
  "nodeId": "job.bronze.nppes",
  "errors": [
    {
      "ts": "2026-06-04T08:14:12Z",
      "batchId": 8312,
      "errorClass": "org.apache.spark.SparkException",
      "message": "Job aborted due to stage failure ...",
      "stackPreview": "at com.hilabs.lakehouse.spark.bronze.NppesLoader$.parseRow ...",
      "recovered": true
    }
  ]
}
```

### Live streams (SSE)

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| GET | `/api/v1/pipeline/stream` | — | `text/event-stream` of `PipelineDelta` | Push pipeline-wide status changes (state transitions, batch completions, errors). |
| GET | `/api/v1/pipeline/nodes/{nodeId}/logs/stream?level=INFO&from=tail` | — | `text/event-stream` of `LogEvent` | Tail driver/executor logs for a node. |
| GET | `/api/v1/query/{queryId}/stream` | — | `text/event-stream` of `QueryProgressEvent` | Push query progress + final rows. |

```jsonc
// SSE event types are encoded via `event:` field on the SSE frame.

// event: node-status
data: {
  "ts": "2026-06-04T11:23:05Z",
  "nodeId": "job.bronze.nppes",
  "field": "state",
  "from": "STARTING",
  "to":   "RUNNING"
}

// event: batch-complete
data: {
  "ts": "2026-06-04T11:23:05Z",
  "nodeId": "job.bronze.nppes",
  "batchId": 8422,
  "inputRows": 39220,
  "durationMs": 4001,
  "snapshotIdWritten": 5739281937412938480
}

// event: error
data: {
  "ts": "...",
  "nodeId": "job.silver.provider",
  "errorClass": "...",
  "message": "..."
}

// LogEvent
data: {
  "ts": "2026-06-04T11:23:05.214Z",
  "level": "INFO",
  "thread": "stream-execution-thread-bronze-nppes-loader",
  "logger": "org.apache.spark.sql.execution.streaming.MicroBatchExecution",
  "message": "Streaming query made progress: { id: ... }",
  "source": "driver"   // driver | executor-0 | executor-1 ...
}

// QueryProgressEvent
event: progress
data: { "queryId": "q_8f2a", "state": "RUNNING", "stagesDone": 3, "stagesTotal": 5, "processedRows": 412000 }

event: result
data: { "queryId": "q_8f2a", "state": "FINISHED", "columns":[...], "rows":[[...],...], "rowCount": 100 }
```

### Data browse

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| GET | `/api/v1/tables?layer=bronze\|silver\|gold` | — | `TableListResponse` | List all Iceberg tables, optionally filtered by namespace/layer. |
| GET | `/api/v1/tables/{namespace}/{table}` | — | `TableDetailResponse` | Full schema, partition spec, sort order, stats, current snapshot id. |
| GET | `/api/v1/tables/{namespace}/{table}/sample?limit=100&snapshotId=` | — | `SampleResponse` | Sample rows (Trino `SELECT * LIMIT n` against current or named snapshot). |
| GET | `/api/v1/tables/{namespace}/{table}/snapshots?limit=50` | — | `SnapshotListResponse` | Snapshot history with summaries. |
| GET | `/api/v1/tables/{namespace}/{table}/snapshots/{snapshotId}/sample?limit=100` | — | `SampleResponse` | Sample rows as of a specific snapshot. |
| GET | `/api/v1/tables/{namespace}/{table}/schema/history` | — | `SchemaHistoryResponse` | Schema evolution events. |
| GET | `/api/v1/tables/{namespace}/{table}/partitions?limit=200` | — | `PartitionListResponse` | Partition stats from Iceberg `partitions` metadata table. |
| GET | `/api/v1/tables/{namespace}/{table}/files?limit=200&snapshotId=` | — | `FileListResponse` | Data file listing from `files` metadata table. |

```jsonc
// TableListResponse
{
  "tables": [
    {
      "namespace": "bronze",
      "name": "nppes_npi",
      "fullName": "bronze.nppes_npi",
      "rowCount": 9554321,
      "totalDataFileBytes": 41200223344,
      "fileCount": 184,
      "currentSnapshotId": 5739281937412938472,
      "lastUpdated": "2026-06-04T11:22:48Z",
      "format": "ICEBERG",
      "formatVersion": 2,
      "writeMode": "COPY_ON_WRITE"
    }
  ],
  "totalCount": 32
}

// TableDetailResponse
{
  "namespace": "bronze",
  "name": "nppes_npi",
  "currentSnapshotId": 5739281937412938472,
  "formatVersion": 2,
  "schema": {
    "schemaId": 4,
    "columns": [
      { "id": 1,   "name": "npi",                  "type": "string",    "required": true,  "doc": "" },
      { "id": 2,   "name": "entity_type_code",     "type": "int",       "required": false, "doc": "" },
      { "id": 3,   "name": "provider_last_name",   "type": "string",    "required": false },
      // ...330 source cols
      { "id": 331, "name": "_ingest_ts",           "type": "timestamptz", "required": true },
      { "id": 332, "name": "_src_path",            "type": "string",      "required": true },
      { "id": 333, "name": "_src_checksum",        "type": "string",      "required": true },
      { "id": 334, "name": "_src_event_ts",        "type": "timestamptz", "required": true },
      { "id": 335, "name": "_src_dataset_ver",     "type": "string",      "required": true },
      { "id": 336, "name": "_kafka_offset",        "type": "long",        "required": true },
      { "id": 337, "name": "_ingest_mode",         "type": "string",      "required": true }
    ]
  },
  "partitionSpec": {
    "specId": 0,
    "fields": [
      { "name": "ingest_day", "transform": "day(_ingest_ts)", "sourceField": "_ingest_ts" }
    ]
  },
  "sortOrder": { "orderId": 0, "fields": [ { "field": "npi", "direction": "ASC", "nullOrder": "NULLS_LAST" } ] },
  "properties": {
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "format-version": "2"
  },
  "stats": {
    "rowCount": 9554321,
    "totalDataFileBytes": 41200223344,
    "fileCount": 184,
    "avgFileBytes": 223914257
  }
}

// SampleResponse  (shared with /query)
{
  "columns": [
    { "name": "npi", "type": "string" },
    { "name": "provider_last_name", "type": "string" }
  ],
  "rows": [
    ["1234567890", "SMITH"],
    ["1234567891", "DOE"]
  ],
  "rowCount": 100,
  "truncated": false,
  "snapshotId": 5739281937412938472,
  "executionMs": 432
}

// SnapshotListResponse
{
  "snapshots": [
    {
      "snapshotId": 5739281937412938472,
      "parentSnapshotId": 5739281937412938460,
      "committedAt": "2026-06-04T11:22:48Z",
      "operation": "append",     // append | overwrite | delete | replace
      "manifestListPath": "s3://warehouse/bronze/nppes_npi/metadata/snap-...-avro",
      "summary": {
        "added-data-files": "2",
        "added-records": "41250",
        "added-files-size": "18452112",
        "total-records": "9554321",
        "total-data-files": "184"
      }
    }
  ]
}

// SchemaHistoryResponse
{
  "events": [
    {
      "schemaId": 4,
      "snapshotIdIntroduced": 5739281937412938200,
      "introducedAt": "2026-05-15T03:11:00Z",
      "diff": {
        "added":   [ { "id": 337, "name": "_ingest_mode", "type": "string" } ],
        "renamed": [],
        "dropped": [],
        "typeChanged": []
      }
    }
  ]
}

// PartitionListResponse
{
  "partitionSpecFields": ["ingest_day"],
  "partitions": [
    { "values": ["2026-06-04"], "recordCount": 41250, "fileCount": 2, "totalBytes": 18452112 }
  ]
}

// FileListResponse
{
  "snapshotId": 5739281937412938472,
  "files": [
    {
      "path": "s3://warehouse/bronze/nppes_npi/data/ingest_day=2026-06-04/00000-0-abc.parquet",
      "fileFormat": "PARQUET",
      "recordCount": 20000,
      "fileSizeBytes": 9200000,
      "partition": { "ingest_day": "2026-06-04" }
    }
  ]
}
```

### Query

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| POST | `/api/v1/query` | `QueryRequest` | `QueryResponse` | Submit SQL to Trino synchronously (bounded by `timeoutMs`). |
| POST | `/api/v1/query/async` | `QueryRequest` | `{ queryId }` | Submit SQL, return immediately. |
| GET | `/api/v1/query/{queryId}/status` | — | `QueryStatusResponse` | Poll status. |
| GET | `/api/v1/query/{queryId}/result?offset=0&limit=1000` | — | `SampleResponse` | Page through buffered results. |
| GET | `/api/v1/query/{queryId}/stream` | — | SSE | Live progress. |
| DELETE | `/api/v1/query/{queryId}` | — | `204` | Cancel a running query. |
| GET | `/api/v1/query/history?limit=50&user=` | — | `QueryHistoryResponse` | Recent queries (audit log). |
| POST | `/api/v1/query/time-travel` | `TimeTravelQueryRequest` | `QueryResponse` | SQL with `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` injected. |
| POST | `/api/v1/query/explain` | `QueryRequest` | `{ plan: "..." }` | `EXPLAIN ANALYZE` (text). |

```jsonc
// QueryRequest
{
  "sql": "SELECT npi, provider_last_name FROM bronze.nppes_npi LIMIT 100",
  "limit": 1000,
  "timeoutMs": 30000,
  "catalog": "iceberg",         // optional override; default 'iceberg'
  "schema":  "bronze"           // optional default schema
}

// QueryResponse (synchronous)
{
  "queryId": "q_8f2a",
  "state": "FINISHED",
  "columns": [
    { "name": "npi", "type": "varchar" },
    { "name": "provider_last_name", "type": "varchar" }
  ],
  "rows": [ ["1234567890","SMITH"], ["1234567891","DOE"] ],
  "rowCount": 100,
  "truncated": false,
  "executionMs": 432,
  "trinoQueryId": "20260604_112305_00042_abcde",
  "trinoUiUrl": "http://trino:8080/ui/query.html?20260604_112305_00042_abcde"
}

// QueryStatusResponse
{
  "queryId": "q_8f2a",
  "state": "RUNNING",       // QUEUED | RUNNING | FINISHED | FAILED | CANCELED
  "submittedAt": "2026-06-04T11:23:00Z",
  "startedAt":   "2026-06-04T11:23:01Z",
  "finishedAt":  null,
  "stages": { "total": 5, "done": 3, "running": 1 },
  "processedRows": 412000,
  "processedBytes": 19200000,
  "error": null
}

// TimeTravelQueryRequest
{
  "sql": "SELECT count(*) FROM bronze.nppes_npi",
  "asOfSnapshotId": 5739281937412938200,
  "asOfTimestamp":  null                   // either-or
}
```

### Job control

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| GET | `/api/v1/jobs` | — | `JobListResponse` | All registered streaming apps. |
| GET | `/api/v1/jobs/{jobId}` | — | `JobDetailResponse` | One job (config + runtime). |
| POST | `/api/v1/jobs/{jobId}/start` | `{ overrides?: {...} }` | `JobActionResponse` | Submit via Spark REST. |
| POST | `/api/v1/jobs/{jobId}/stop` | `{ graceful: true }` | `JobActionResponse` | Stop streaming query (graceful = wait for current batch). |
| POST | `/api/v1/jobs/{jobId}/pause` | — | `JobActionResponse` | Pause = set trigger to never; do not kill driver. |
| POST | `/api/v1/jobs/{jobId}/resume` | — | `JobActionResponse` | Reverse pause. |
| POST | `/api/v1/jobs/{jobId}/restart` | `{ graceful: true }` | `JobActionResponse` | Stop + start. |
| POST | `/api/v1/jobs/{jobId}/checkpoint/reset` | `{ from: "earliest"\|"latest"\|"offset", offsets?: {...}, confirm: "RESET" }` | `JobActionResponse` | Reset Kafka consumer offset / wipe Spark checkpoint dir. |
| GET | `/api/v1/jobs/{jobId}/checkpoint` | — | `CheckpointInfoResponse` | Latest committed Kafka offsets + checkpoint path. |
| GET | `/api/v1/jobs/{jobId}/spark/ui` | — | `{ url }` | Resolved Spark UI URL for iframe. |
| GET | `/api/v1/jobs/{jobId}/queries` | — | `StreamingQueriesResponse` | All active streaming queries on driver. |

```jsonc
// JobListResponse
{
  "jobs": [
    {
      "jobId": "bronze-nppes-loader",
      "kind": "BRONZE_LOADER",
      "layer": "bronze",
      "state": "RUNNING",
      "sparkAppId": "app-20260604092101-0034",
      "lastBatchAt": "2026-06-04T11:22:48Z",
      "lagSeconds": 12
    }
  ]
}

// JobDetailResponse  (same fields as NodeDetailResponse for SPARK_JOB)

// JobActionResponse
{
  "jobId": "bronze-nppes-loader",
  "action": "STOP",
  "accepted": true,
  "newState": "STOPPING",
  "issuedAt": "2026-06-04T11:23:05Z",
  "trackingId": "act_2c91",
  "sparkSubmissionId": "driver-20260604112305-0099"
}

// CheckpointInfoResponse
{
  "jobId": "bronze-nppes-loader",
  "checkpointPath": "s3a://warehouse/checkpoints/bronze/nppes_npi/",
  "lastCommitBatchId": 8422,
  "lastCommitTs": "2026-06-04T11:23:00Z",
  "kafka": {
    "topic": "ingest.events.nppes",
    "offsets": { "0": 124002, "1": 123980, "2": 123991 }
  }
}

// StreamingQueriesResponse
{
  "sparkAppId": "app-20260604092101-0034",
  "queries": [
    {
      "id": "f12b6a-...",
      "runId": "9a82c-...",
      "name": "bronze-nppes-loader",
      "isActive": true,
      "lastProgress": { "batchId": 8422, "inputRowsPerSecond": 1372.4, "durationMs": { "addBatch": 3800 } }
    }
  ]
}
```

### Ingestion replay

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| POST | `/api/v1/ingest/replay` | `ReplayRequest` | `ReplayResponse` | Re-publish a pointer message (existing file) to Kafka. |
| POST | `/api/v1/ingest/publish` | `PointerMessage` (full envelope) | `ReplayResponse` | Force-publish a custom pointer message. |
| GET | `/api/v1/ingest/pending` | — | `PendingFilesResponse` | Files in `landing/incoming/` not yet referenced by a published pointer. |
| GET | `/api/v1/ingest/history?dataset=&limit=` | — | `IngestHistoryResponse` | Published pointers + outcome. |
| POST | `/api/v1/ingest/retry-batch` | `{ jobId, batchId, reason }` | `JobActionResponse` | Reset checkpoint to before batchId and let the job re-consume. |
| GET | `/api/v1/ingest/datasets` | — | `DatasetCatalogResponse` | Known datasets with expected schema hints. |

```jsonc
// ReplayRequest
{
  "datasetId": "nppes_npi",
  "s3Path": "s3://landing/incoming/nppes/2026-06-NPPES.zip",
  "primaryFileInZip": "npidata_pfile_20260601-20260630.csv",
  "format": "csv-in-zip",
  "ingestMode": "snapshot",
  "schemaHintUri": "s3://schemas/nppes/2026-06.json",
  "rowCountHint": 9554321,
  "checksumMd5": "8f6a3c...",
  "datasetVersion": "2026-06",
  "reason": "manual replay - bronze loader had bad partition"
}

// ReplayResponse
{
  "eventId": "ev_5821af",
  "topic": "ingest.events.nppes",
  "partition": 1,
  "offset": 124003,
  "publishedAt": "2026-06-04T11:23:05Z",
  "producerId": "control-plane-ui",
  "pointerMessage": {
    "event_id": "ev_5821af",
    "producer_id": "control-plane-ui",
    "dataset_id": "nppes_npi",
    "dataset_version": "2026-06",
    "s3_path": "s3://landing/incoming/nppes/2026-06-NPPES.zip",
    "format": "csv-in-zip",
    "primary_file_in_zip": "npidata_pfile_20260601-20260630.csv",
    "schema_hint_uri": "s3://schemas/nppes/2026-06.json",
    "row_count_hint": 9554321,
    "checksum_md5": "8f6a3c...",
    "event_ts": "2026-06-04T11:23:05Z",
    "ingest_mode": "snapshot"
  }
}

// PendingFilesResponse
{
  "scannedAt": "2026-06-04T11:23:05Z",
  "files": [
    {
      "s3Path": "s3://landing/incoming/nppes/2026-06-NPPES.zip",
      "sizeBytes": 1843200000,
      "lastModified": "2026-06-04T03:11:00Z",
      "etag": "8f6a3c...",
      "datasetGuess": "nppes_npi",
      "pointed": false
    }
  ]
}

// IngestHistoryResponse
{
  "items": [
    {
      "eventId": "ev_5821af",
      "datasetId": "nppes_npi",
      "publishedAt": "2026-06-04T11:23:05Z",
      "topic": "ingest.events.nppes",
      "offset": 124003,
      "consumedByJobs": ["bronze-nppes-loader"],
      "bronzeSnapshotIdWritten": 5739281937412938480,
      "status": "DELIVERED"      // DELIVERED | CONSUMED | WRITTEN | FAILED
    }
  ]
}

// DatasetCatalogResponse
{
  "datasets": [
    {
      "datasetId": "nppes_npi",
      "label": "NPPES NPI main",
      "topic": "ingest.events.nppes",
      "targetBronzeTable": "bronze.nppes_npi",
      "expectedColumnCount": 330,
      "cadence": "MONTHLY_FULL",
      "ingestMode": "snapshot",
      "landingPrefix": "s3://landing/incoming/nppes/",
      "filePattern": "*.zip",
      "primaryFilePattern": "npidata_pfile_*.csv"
    }
  ]
}
```

### Kafka

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| GET | `/api/v1/kafka/topics` | — | `KafkaTopicListResponse` | All topics with partition + replication info. |
| GET | `/api/v1/kafka/topics/{topic}` | — | `KafkaTopicDetailResponse` | One topic detail + size + watermarks. |
| GET | `/api/v1/kafka/topics/{topic}/peek?limit=50&fromOffset=&partition=` | — | `KafkaPeekResponse` | Peek N messages (read-only). |
| GET | `/api/v1/kafka/topics/{topic}/lag` | — | `KafkaLagResponse` | Per-consumer-group lag. |
| GET | `/api/v1/kafka/consumer-groups` | — | `KafkaConsumerGroupListResponse` | All consumer groups. |
| GET | `/api/v1/kafka/consumer-groups/{groupId}/offsets` | — | `KafkaOffsetsResponse` | Committed offsets per partition. |
| POST | `/api/v1/kafka/consumer-groups/{groupId}/offsets/reset` | `{ topic, partition, offset \| earliest \| latest, confirm: "RESET" }` | `KafkaOffsetResetResponse` | Reset a group offset (gated). |

```jsonc
// KafkaTopicListResponse
{
  "topics": [
    {
      "name": "ingest.events.nppes",
      "partitions": 3,
      "replicationFactor": 3,
      "totalMessages": 124003,
      "sizeBytes": 84200000,
      "config": { "retention.ms": "604800000", "cleanup.policy": "delete" }
    }
  ]
}

// KafkaPeekResponse
{
  "topic": "ingest.events.nppes",
  "messages": [
    {
      "partition": 1,
      "offset": 124003,
      "timestamp": "2026-06-04T11:23:05Z",
      "key": "nppes_npi",
      "headers": { "content-type": "application/json", "producer-id": "control-plane-ui" },
      "valuePreview": "{\"event_id\":\"ev_5821af\",\"dataset_id\":\"nppes_npi\",...}",
      "valueSizeBytes": 412
    }
  ]
}

// KafkaLagResponse
{
  "topic": "ingest.events.nppes",
  "groups": [
    {
      "groupId": "bronze-nppes-loader",
      "totalLag": 12,
      "perPartition": [
        { "partition": 0, "committedOffset": 41300, "endOffset": 41304, "lag": 4 },
        { "partition": 1, "committedOffset": 41299, "endOffset": 41304, "lag": 5 },
        { "partition": 2, "committedOffset": 41301, "endOffset": 41304, "lag": 3 }
      ]
    }
  ]
}
```

### Snapshots / time travel

Covered by `/api/v1/tables/.../snapshots/...` (browse) + `/api/v1/query/time-travel` (read). One more for **rollback** (POC: gated):

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| POST | `/api/v1/tables/{namespace}/{table}/rollback` | `{ toSnapshotId, confirm: "ROLLBACK" }` | `RollbackResponse` | Rollback table to a prior snapshot (Iceberg `manageSnapshots().rollbackTo`). |
| POST | `/api/v1/tables/{namespace}/{table}/expire-snapshots` | `{ olderThan: ISO8601, retainLast: 5 }` | `MaintenanceResponse` | Expire old snapshots. |

```jsonc
// RollbackResponse
{
  "table": "bronze.nppes_npi",
  "fromSnapshotId": 5739281937412938480,
  "toSnapshotId":   5739281937412938460,
  "rolledBackAt":   "2026-06-04T11:23:05Z"
}
```

### Metrics dashboard

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| GET | `/api/v1/metrics/throughput?nodeId=&fromTs=&toTs=&stepSec=60` | — | `TimeSeriesResponse` | Rows/sec per node. |
| GET | `/api/v1/metrics/lag?nodeId=&fromTs=&toTs=&stepSec=60` | — | `TimeSeriesResponse` | Lag seconds per node. |
| GET | `/api/v1/metrics/error-rate?nodeId=&fromTs=&toTs=&stepSec=60` | — | `TimeSeriesResponse` | Errors/min per node. |
| GET | `/api/v1/metrics/summary` | — | `MetricsSummaryResponse` | Top-line numbers for dashboard hero cards. |

```jsonc
// TimeSeriesResponse
{
  "metric": "throughput.rows_per_sec",
  "nodeId": "job.bronze.nppes",
  "stepSec": 60,
  "fromTs": "2026-06-04T10:00:00Z",
  "toTs":   "2026-06-04T11:00:00Z",
  "points": [
    { "ts": "2026-06-04T10:00:00Z", "value": 1372.4 },
    { "ts": "2026-06-04T10:01:00Z", "value": 1401.2 }
  ]
}

// MetricsSummaryResponse
{
  "asOf": "2026-06-04T11:23:05Z",
  "totalRowsLast24h": 8842410,
  "totalBytesLast24h": 4214000000,
  "activeJobs": 7,
  "failedJobs": 0,
  "tablesByLayer": { "bronze": 8, "silver": 12, "gold": 5 },
  "topNodesByLag": [
    { "nodeId": "job.silver.provider", "lagSeconds": 84 }
  ]
}
```

### Settings

| METHOD | PATH | Request body | Response | Description |
|---|---|---|---|---|
| GET | `/api/v1/settings` | — | `SettingsResponse` | Read effective config (redacted). |
| GET | `/api/v1/settings/catalog` | — | `CatalogConfigResponse` | Iceberg JDBC catalog config + warehouse path. |
| GET | `/api/v1/settings/environment` | — | `{ env: "local"\|"dev"\|"prod", buildSha, startedAt }` | Environment info. |
| GET | `/api/v1/settings/feature-flags` | — | `FeatureFlagsResponse` | All flags. |
| PUT | `/api/v1/settings/feature-flags/{flag}` | `{ enabled: true }` | `FeatureFlagsResponse` | Toggle a flag. |
| GET | `/api/v1/settings/health` | — | `HealthResponse` | Component health: catalog DB, Trino, Kafka, Spark master, S3. |

```jsonc
// CatalogConfigResponse
{
  "catalogType": "JDBC",
  "warehouseLocation": "s3a://warehouse/",
  "jdbcUrl": "jdbc:postgresql://catalog-pg:5432/iceberg_catalog",
  "fileIoImpl": "org.apache.iceberg.aws.s3.S3FileIO",
  "s3Endpoint": "http://minio:9000",
  "namespaces": ["bronze", "silver", "gold", "system"]
}

// HealthResponse
{
  "asOf": "2026-06-04T11:23:05Z",
  "overall": "UP",
  "components": [
    { "name": "iceberg-catalog-db", "status": "UP",   "latencyMs": 4 },
    { "name": "trino",              "status": "UP",   "latencyMs": 38 },
    { "name": "kafka",              "status": "UP",   "latencyMs": 12, "brokers": 3 },
    { "name": "spark-master",       "status": "UP",   "latencyMs": 22, "workers": 4 },
    { "name": "s3-minio",           "status": "UP",   "latencyMs": 9 }
  ]
}
```

## Backend integrations

### Iceberg JDBC Catalog (catalog browse, schema, snapshots, partitions, files)

- Use `org.apache.iceberg.jdbc.JdbcCatalog` initialized once at boot in `IcebergCatalogConfig`. Set `CatalogProperties.URI` to the catalog Postgres JDBC URL and `CatalogProperties.WAREHOUSE_LOCATION` to `s3a://warehouse/`. Configure `org.apache.iceberg.aws.s3.S3FileIO` with MinIO endpoint override.
- `IcebergCatalogService` exposes blocking methods (`listTables`, `loadTable`, `getSnapshots`); calls are wrapped in `Mono.fromCallable(...).subscribeOn(Schedulers.boundedElastic())` because the Iceberg Java API is blocking.
- Snapshot history: `table.snapshots()` returns `Iterable<Snapshot>` with `summary()` map already populated by writers — no extra DB reads.
- Schema history: iterate `table.schemas()` + cross-reference with snapshots via `schemaId`. Diffs computed on-demand by `SchemaHistoryService` (small N).
- Partition & file metadata: use Iceberg metadata tables via `MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.PARTITIONS)` and `MetadataTableType.FILES`, scan with `IcebergGenerics.read(...)`. Limit aggressively (UI shows first 200).
- **Do NOT use Iceberg for sample data reads** — go through Trino (handles predicate pushdown, type coercion, paging).

### Trino (sample rows, free-form query, time travel)

- **Queries:** Trino JDBC driver. `TrinoDataSourceConfig` builds a `DataSource` with `jdbc:trino://trino:8080/iceberg/bronze?user=control-plane`. `TrinoJdbcClient` provides a `Mono<QueryResult> execute(String sql, int limit, Duration timeout)` that runs on `boundedElastic`, uses `Statement.setQueryTimeout`, streams the `ResultSet` row-by-row into a bounded `List<List<Object>>`, returns the Trino `queryId` from `((TrinoStatement) stmt).getQueryId()`.
- **Cancellation:** keep a `ConcurrentHashMap<String, TrinoStatement>` in `QueryRegistry`; `DELETE /query/{id}` calls `statement.cancel()`.
- **Query stats / progress (for SSE):** `TrinoRestClient` is a Spring `WebClient` against Trino's REST API at `GET /v1/query/{trinoQueryId}` to pull `state`, `stages.totalStages`, `stages.completedStages`, `processedRows`, `processedBytes`. Poll every 1s while query is RUNNING and push to SSE sink.
- **Time travel:** `TrinoQueryService.timeTravel(sql, snapshotId, ts)` rewrites the FROM clauses. Trino's Iceberg connector supports `SELECT ... FROM iceberg.bronze.nppes_npi FOR VERSION AS OF <snapshotId>` and `FOR TIMESTAMP AS OF TIMESTAMP '...'`. Use a SQL parser (`io.trino.sql.parser.SqlParser`) to inject the clause safely; reject SQL that contains multiple SELECTs or DML.
- **EXPLAIN:** `EXPLAIN (TYPE LOGICAL, FORMAT TEXT) <sql>`.
- **Query history:** persist `{queryId, trinoQueryId, sql, user, submittedAt, finishedAt, state, rowCount, bytesProcessed}` to `query_audit` table in the control-plane Postgres meta DB.

### Spark Master REST API (job lifecycle + UI iframe)

Standalone Spark master exposes a REST submission server at `:6066` (`spark.master.rest.enabled=true`) and a JSON status server at `:8080/json/`.

- **Start:** `SparkMasterRestClient.submit(jobConfig)` → POST `http://spark-master:6066/v1/submissions/create` with `{appResource, mainClass, sparkProperties, ...}`. Returns `submissionId`.
- **Stop/kill:** POST `http://spark-master:6066/v1/submissions/kill/{submissionId}`.
- **Status:** GET `http://spark-master:6066/v1/submissions/status/{submissionId}` + GET `http://spark-master:8080/json/` for the worker/app inventory.
- **Spark UI iframe URL:** Spark master proxies the running driver UI at `http://spark-master:8080/proxy/{appId}/`. `GET /api/v1/jobs/{jobId}/spark/ui` returns this URL; the UI iframes it directly.
- **Streaming query metrics (richer than master JSON):** `SparkAppRestClient` calls the driver's Spark UI REST API at `http://spark-master:8080/proxy/{appId}/api/v1/applications/{appId}/streaming/statistics` and `/streaming/queries` to get batch durations, input rates, last progress JSON.
- **Pause/resume:** Spark Structured Streaming has no native pause. Two options for POC:
  1. **Re-deploy with `Trigger.AvailableNow` disabled + processing-time → Once**: heavy-handed, restarts driver.
  2. **Driver-side control channel** (recommended): each Spark app embeds a small HTTP listener (`spark.ui.port + 100`) that exposes `POST /control/pause` and `POST /control/resume`. Inside the streaming app's `foreachBatch`, check a `volatile boolean paused` flag; if set, sleep & skip MERGE. `SparkJobLifecycleService` POSTs to this endpoint after resolving the driver host from Spark master's `json/` inventory.
- **Restart:** stop + wait for terminal status + re-submit with the same config. Tracked via `trackingId` returned in `JobActionResponse`.
- **Checkpoint reset:** the streaming apps store checkpoints in `s3a://warehouse/checkpoints/<job>/`. `CheckpointService.reset()` uses S3 client to list & delete the prefix (gated by `confirm: "RESET"`), then resubmits the job with `startingOffsets=earliest|latest|explicit-json` in `spark.conf`.

### Spark driver logs (SSE tail)

POC choice: **shared volume + tail-file via `java.nio.file.WatchService`**.

- Spark master and workers are deployed in docker-compose with a shared volume `/var/log/spark/` mounted into the control-plane container as well. Driver `log4j2.xml` writes to `/var/log/spark/<appId>/driver.log` (one file per app, rotated daily).
- `DriverLogTailService.tail(nodeId, level)` resolves the file path from Spark master inventory (`appId` → log path convention), opens it with `FileChannel.open(... READ)`, seeks to EOF, registers the parent dir with `WatchService` for `ENTRY_MODIFY`, and emits new bytes line-by-line to a `Sinks.Many<LogEvent>` filtered by `level`.
- Each SSE subscriber gets its own filter view of the same sink; sink is `Sinks.many().multicast().onBackpressureBuffer(2048, /*autoCancel*/ false)`. Slow consumers see dropped frames with an `event: warning` notice.
- Production swap-in: Loki + Promtail with Grafana. For the POC, file-tail is enough and avoids a new infra dependency.

### Kafka admin (offsets, lag, peek)

- `KafkaAdminClientWrapper` wraps `AdminClient` (one client, reused, lifecycle-managed by Spring). Configured with bootstrap servers from `application.yml`.
- **Topics list:** `adminClient.listTopics().names()` + `describeTopics(...)` + `describeConfigs(...)`. For size: `describeLogDirs(brokerIds)`.
- **Lag:** for each consumer group, `adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()` for committed offsets; `adminClient.listOffsets(topicPartitions, OffsetSpec.latest())` for end offsets. Lag = end − committed.
- **Peek:** create a transient `KafkaConsumer<byte[], byte[]>` with a unique random group id (no commits), `assign(partitions)`, `seek(partition, fromOffset)` (or `seekToEnd` then back N), `poll(Duration.ofMillis(500))`, deserialize header bytes + render first 1KB of value as preview. Close consumer.
- **Offset reset:** `adminClient.alterConsumerGroupOffsets(...)` — only allowed when the group has no active members (Kafka rejects otherwise). Returned in error message; UI must stop the job first.

### File watcher (landing zone)

POC: `LandingZoneScannerService` runs both periodic poll **and** a watcher.

- **Periodic (default 60s):** `S3Client.listObjectsV2Paginator(prefix="incoming/")` against MinIO. Cross-reference each key against the `replay_audit` / `ingest_history` table (control-plane meta DB) — anything not yet pointed-at shows up in `/api/v1/ingest/pending`.
- **Real-time (local dev only):** if `s3.local.mount` config is set, use `java.nio.file.WatchService` on the mounted directory and emit SSE events `event: new-file` on the `/api/v1/pipeline/stream` channel. In real AWS, swap to S3 EventBridge → SQS → control-plane (out of POC scope; documented as the prod path).

## SSE / push channel choice

**Decision: SSE for all three (pipeline status, log tail, query progress). No WebSocket.**

Justification:

1. **All three streams are server → client only.** SSE matches the model exactly; WebSocket's bidirectionality is dead weight.
2. **Auto-reconnect, last-event-id, EventSource API** is built into every browser. The React app uses `EventSource` directly (with `event-source-polyfill` for headers/auth). No SockJS/STOMP/SignalR runtime to ship.
3. **HTTP/2 multiplexes** SSE streams over one TCP connection. The UI typically opens 2-3 streams (pipeline + one log tail + maybe one query progress) — fits comfortably.
4. **WebFlux + Reactor support is native:** controllers return `Flux<ServerSentEvent<T>>` and Spring handles framing, heartbeats, content-type.
5. **Behind a load balancer / proxy:** SSE is plain HTTP, easier to terminate at NGINX/ALB than WebSocket (no `Upgrade` header dance, no idle-timeout traps). MinIO and Trino backends are also plain HTTP — keeps the whole stack uniform.
6. **Heartbeat:** every 15s emit `event: heartbeat` `data: {ts}` per stream so intermediate proxies don't kill idle connections.
7. **Backpressure:** Reactor `Sinks.many().multicast().onBackpressureBuffer(2048, false)` per topic. Slow clients see dropped events with an explicit `event: lag` warning; they can re-fetch a snapshot via the GET endpoint and resume.

The one place WebSocket would win — interactive REPL — we don't need; the SQL console uses request/response POST with progress polled via a separate SSE channel.

## Security / auth for POC

**Recommendation: HTTP Basic + Spring Security in-memory user, behind localhost / VPN-only.** Reasoning:

- Single-tenant POC, audience is the internal HiLabs team, behind corp VPN. Full OIDC isn't worth the wiring at POC stage.
- Anonymous open is **not** acceptable even for POC because endpoints can stop jobs, reset Kafka offsets, and rollback Iceberg tables — those are destructive. A stray browser tab on a shared dev box should not be able to nuke `bronze.nppes_npi`.
- Use Spring Security `SecurityWebFilterChain`:
  - Two roles: `VIEWER` (all `GET` + `POST /api/v1/query*`) and `OPERATOR` (everything).
  - Destructive endpoints (`POST /jobs/*/stop`, `*/checkpoint/reset`, `*/rollback`, `kafka/.../offsets/reset`) require `OPERATOR` **and** a `confirm: "<TOKEN>"` body field — defense in depth against a hijacked viewer session.
  - Two seeded users via `spring.security.user.*` properties + a third via a `users.yaml` file mounted at deploy time.
- CSRF disabled (it's a JSON API consumed by SPA with `Authorization: Basic ...` header — no cookie-bound auth).
- CORS: allow only the configured UI origin (`http://localhost:5173` for Vite dev, the deployed UI URL otherwise).
- Every destructive action writes an audit row `{actor, action, target, params, ts, accepted, error}` to `control_plane_audit` Postgres table.
- Production path (documented but out of POC scope): swap basic auth for OIDC (Keycloak), keep the role model, add `mTLS` between control-plane and Spark driver control endpoints.

## OpenAPI doc generation

- `springdoc-openapi-starter-webflux-ui` at v2.6.0.
- Swagger UI mounted at `/api/swagger-ui.html`; raw spec at `/api/v3/api-docs`.
- `OpenApiConfig` registers a `GroupedOpenApi` bean with `pathsToMatch("/api/v1/**")` and a global `Components.securitySchemes("basicAuth", new SecurityScheme().type(HTTP).scheme("basic"))`.
- All controller methods annotated with `@Operation(summary, description)` and `@ApiResponse` for the non-200 cases. All request/response records carry `@Schema(description = "...")` on each field. SSE endpoints annotated with `@ApiResponse(content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE, schema = @Schema(implementation = LogEvent.class)))` so the contract is discoverable even though Swagger UI can't render the live stream.
- Build-time check: a `springdoc-openapi-maven-plugin` execution dumps `openapi.json` to `target/` during `verify`, and a follow-up Spectral lint step in CI fails the build on contract regressions. The same `openapi.json` is published to the UI repo so the React SDK can be code-generated from it (`openapi-typescript-codegen`).