> NOTE: This synthesizer doc was produced when Silver was still 'fully denormalized'. The Silver section (5) is OBSOLETE — see the separate FHIR Silver outputs once the redesign workflow completes.

", "to": "producer-svc",     "kind": "FILE_DROP" },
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

#### Live streams (SSE)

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

#### Data browse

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

#### Query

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

#### Job control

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

#### Ingestion replay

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

#### Kafka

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

#### Snapshots / time travel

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

#### Metrics dashboard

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

#### Settings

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

### 9.4 Backend integrations

#### Iceberg JDBC Catalog (catalog browse, schema, snapshots, partitions, files)

- Use `org.apache.iceberg.jdbc.JdbcCatalog` initialized once at boot in `IcebergCatalogConfig`. Set `CatalogProperties.URI` to the catalog Postgres JDBC URL and `CatalogProperties.WAREHOUSE_LOCATION` to `s3a://warehouse/`. Configure `org.apache.iceberg.aws.s3.S3FileIO` with MinIO endpoint override.
- `IcebergCatalogService` exposes blocking methods (`listTables`, `loadTable`, `getSnapshots`); calls are wrapped in `Mono.fromCallable(...).subscribeOn(Schedulers.boundedElastic())` because the Iceberg Java API is blocking.
- Snapshot history: `table.snapshots()` returns `Iterable<Snapshot>` with `summary()` map already populated by writers — no extra DB reads.
- Schema history: iterate `table.schemas()` + cross-reference with snapshots via `schemaId`. Diffs computed on-demand by `SchemaHistoryService` (small N).
- Partition & file metadata: use Iceberg metadata tables via `MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.PARTITIONS)` and `MetadataTableType.FILES`, scan with `IcebergGenerics.read(...)`. Limit aggressively (UI shows first 200).
- **Do NOT use Iceberg for sample data reads** — go through Trino (handles predicate pushdown, type coercion, paging).

#### Trino (sample rows, free-form query, time travel)

- **Queries:** Trino JDBC driver. `TrinoDataSourceConfig` builds a `DataSource` with `jdbc:trino://trino:8080/iceberg/bronze?user=control-plane`. `TrinoJdbcClient` provides a `Mono<QueryResult> execute(String sql, int limit, Duration timeout)` that runs on `boundedElastic`, uses `Statement.setQueryTimeout`, streams the `ResultSet` row-by-row into a bounded `List<List<Object>>`, returns the Trino `queryId` from `((TrinoStatement) stmt).getQueryId()`.
- **Cancellation:** keep a `ConcurrentHashMap<String, TrinoStatement>` in `QueryRegistry`; `DELETE /query/{id}` calls `statement.cancel()`.
- **Query stats / progress (for SSE):** `TrinoRestClient` is a Spring `WebClient` against Trino's REST API at `GET /v1/query/{trinoQueryId}` to pull `state`, `stages.totalStages`, `stages.completedStages`, `processedRows`, `processedBytes`. Poll every 1s while query is RUNNING and push to SSE sink.
- **Time travel:** `TrinoQueryService.timeTravel(sql, snapshotId, ts)` rewrites the FROM clauses. Trino's Iceberg connector supports `SELECT ... FROM iceberg.bronze.nppes_npi FOR VERSION AS OF <snapshotId>` and `FOR TIMESTAMP AS OF TIMESTAMP '...'`. Use a SQL parser (`io.trino.sql.parser.SqlParser`) to inject the clause safely; reject SQL that contains multiple SELECTs or DML.
- **EXPLAIN:** `EXPLAIN (TYPE LOGICAL, FORMAT TEXT) <sql>`.
- **Query history:** persist `{queryId, trinoQueryId, sql, user, submittedAt, finishedAt, state, rowCount, bytesProcessed}` to `query_audit` table in the control-plane Postgres meta DB.

#### Spark Master REST API (job lifecycle + UI iframe)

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

#### Spark driver logs (SSE tail)

POC choice: **shared volume + tail-file via `java.nio.file.WatchService`**.

- Spark master and workers are deployed in docker-compose with a shared volume `/var/log/spark/` mounted into the control-plane container as well. Driver `log4j2.xml` writes to `/var/log/spark/<appId>/driver.log` (one file per app, rotated daily).
- `DriverLogTailService.tail(nodeId, level)` resolves the file path from Spark master inventory (`appId` → log path convention), opens it with `FileChannel.open(... READ)`, seeks to EOF, registers the parent dir with `WatchService` for `ENTRY_MODIFY`, and emits new bytes line-by-line to a `Sinks.Many<LogEvent>` filtered by `level`.
- Each SSE subscriber gets its own filter view of the same sink; sink is `Sinks.many().multicast().onBackpressureBuffer(2048, /*autoCancel*/ false)`. Slow consumers see dropped frames with an `event: warning` notice.
- Production swap-in: Loki + Promtail with Grafana. For the POC, file-tail is enough and avoids a new infra dependency.

#### Kafka admin (offsets, lag, peek)

- `KafkaAdminClientWrapper` wraps `AdminClient` (one client, reused, lifecycle-managed by Spring). Configured with bootstrap servers from `application.yml`.
- **Topics list:** `adminClient.listTopics().names()` + `describeTopics(...)` + `describeConfigs(...)`. For size: `describeLogDirs(brokerIds)`.
- **Lag:** for each consumer group, `adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()` for committed offsets; `adminClient.listOffsets(topicPartitions, OffsetSpec.latest())` for end offsets. Lag = end − committed.
- **Peek:** create a transient `KafkaConsumer<byte[], byte[]>` with a unique random group id (no commits), `assign(partitions)`, `seek(partition, fromOffset)` (or `seekToEnd` then back N), `poll(Duration.ofMillis(500))`, deserialize header bytes + render first 1KB of value as preview. Close consumer.
- **Offset reset:** `adminClient.alterConsumerGroupOffsets(...)` — only allowed when the group has no active members (Kafka rejects otherwise). Returned in error message; UI must stop the job first.

#### File watcher (landing zone)

POC: `LandingZoneScannerService` runs both periodic poll **and** a watcher.

- **Periodic (default 60s):** `S3Client.listObjectsV2Paginator(prefix="incoming/")` against MinIO. Cross-reference each key against the `replay_audit` / `ingest_history` table (control-plane meta DB) — anything not yet pointed-at shows up in `/api/v1/ingest/pending`.
- **Real-time (local dev only):** if `s3.local.mount` config is set, use `java.nio.file.WatchService` on the mounted directory and emit SSE events `event: new-file` on the `/api/v1/pipeline/stream` channel. In real AWS, swap to S3 EventBridge → SQS → control-plane (out of POC scope; documented as the prod path).

### 9.5 SSE / push channel choice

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

### 9.6 Security / auth for POC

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

### 9.7 OpenAPI doc generation

- `springdoc-openapi-starter-webflux-ui` at v2.6.0.
- Swagger UI mounted at `/api/swagger-ui.html`; raw spec at `/api/v3/api-docs`.
- `OpenApiConfig` registers a `GroupedOpenApi` bean with `pathsToMatch("/api/v1/**")` and a global `Components.securitySchemes("basicAuth", new SecurityScheme().type(HTTP).scheme("basic"))`.
- All controller methods annotated with `@Operation(summary, description)` and `@ApiResponse` for the non-200 cases. All request/response records carry `@Schema(description = "...")` on each field. SSE endpoints annotated with `@ApiResponse(content = @Content(mediaType = MediaType.TEXT_EVENT_STREAM_VALUE, schema = @Schema(implementation = LogEvent.class)))` so the contract is discoverable even though Swagger UI can't render the live stream.
- Build-time check: a `springdoc-openapi-maven-plugin` execution dumps `openapi.json` to `target/` during `verify`, and a follow-up Spectral lint step in CI fails the build on contract regressions. The same `openapi.json` is published to the UI repo so the React SDK can be code-generated from it (`openapi-typescript-codegen`).

---

## 10. Open decisions

These are the calls that still need a human before code starts:

1. **Final partition bucket counts on a laptop POC.** The spec calls for `bucket(64, NPI)` on `bronze.nppes_npi` and `bucket(128, NPI)` on `bronze.op_general_payments`. On a single-laptop docker-compose Spark worker with 4 cores, 128 buckets produces tiny files and over-shuffles. Decision needed: keep the spec values (production-shaped) or scale down to `bucket(8, NPI)` / `bucket(16, NPI)` for the POC and document the divergence. Recommend: scale-down on local, keep spec values in a `prod.tblproperties` overlay applied via control-plane.

2. **State subset for NPPES + Open Payments.** Loading the full 9.55 M NPPES + 15.4 M Open Payments rows for the POC is ~80 GB of data and ~6 hours of compaction on a laptop. Decision needed: which states to subset. Recommend: **Virginia (VA), Texas (TX), California (CA)** — VA because the user works on VA PDMS so demos resonate, TX/CA because they have the highest provider counts and richest payment data for visually compelling Gold marts. Filter applied at the producer-svc level (extract zip → filter CSV → re-publish smaller file as a derived dataset version `2026-06-VA-TX-CA`). Estimated subset: ~2.5 M NPIs, ~3.8 M payments.

3. **Iceberg branches: keep skipped or enable for the schema-review workflow?** The spec rec is tags-only. But the `REQUIRES_APPROVAL` schema-evolution path naturally maps to a write-on-branch-then-fast-forward pattern. Decision needed: defer branches entirely (POC ships with tags only) vs. add a `wap` (write-audit-publish) branch on Bronze only to demo the schema-review flow end-to-end. Recommend: defer; demo schema-review via the quarantine path documented in 8.6.

4. **Auth model for the control plane.** Spec rec is HTTP Basic + in-memory users. Decision needed: ship Basic Auth for the POC, or wire to HiLabs corp Okta from day one. Recommend: Basic Auth for POC, with two seeded users (`viewer:viewer-poc`, `operator:operator-poc`). Document OIDC swap as a 1-day follow-up.

5. **Log aggregation: tail-file vs Loki.** Spec recommends tail-file via `WatchService` for POC. Decision needed: stay with tail-file (one less container) or run Loki + Promtail + Grafana now so logs survive container restart and the metrics dashboard is unified. Recommend: tail-file for POC, document Loki as the prod swap. The control-plane API's `DriverLogTailService` is the boundary so swapping is a one-class change.

6. **Compaction concurrency cap on a laptop.** Spec calls for `max-concurrent-file-group-rewrites=4` and a dedicated 8×4×16GB Spark pool for maintenance. On a laptop the maintenance pool will starve the streaming apps. Decision needed: lower to `max-concurrent-file-group-rewrites=2` and use the same Spark pool with FIFO scheduling, accepting that compaction can pause streaming briefly. Recommend: yes, lower to 2 for POC; document the prod separation.

7. **Open Payments year scope.** PY2024 General only, or also Research + Ownership/Investment files? Decision needed. Recommend: PY2024 General only for POC. Research and Ownership add value but they have different schemas and would each need their own Bronze table + Silver projection, doubling the work without adding much demo value.

8. **DAC twice-monthly cadence handling.** The DAC file republishes every ~15 days but is a `full_snapshot` each time. Should the Bronze `ingest_mode=full_snapshot` truly do `INSERT OVERWRITE` (replacing all 3.38 M rows each cycle) or `INSERT APPEND` and let Silver dedupe by NPI? Recommend: `INSERT OVERWRITE` on Bronze (matches semantic), with Iceberg snapshot history preserving each prior snapshot for time-travel. This is what the spec already says — flagging only because Bronze "append-only" framing in the spec creates surface confusion with the overwrite path. Need to land on consistent language.

9. **Trino vs DuckDB for the SQL console.** Spec uses Trino. Decision needed: is Trino's container weight (coordinator + worker JVMs, ~3 GB RAM) worth it for the POC, or should the SQL console hit DuckDB-iceberg directly (much lighter, single binary, Iceberg JDBC catalog support is recent but workable)? Recommend: keep Trino — it's the production target and the time-travel SQL syntax is standardized, whereas DuckDB-iceberg time travel is still moving.

10. **Schema-hint URI format and storage.** Spec says `s3a://warehouse/_schemas/<dataset>/<version>.json` with JSON Schema. Decision needed: JSON Schema vs Spark `StructType` JSON serialization vs Avro IDL. Recommend: a thin wrapper around Spark's `StructType.json()` (call it `schema_hint_v1.json`) plus a `column_metadata.json` next to it for human-readable descriptions. Spark can `StructType.fromJson` directly; producer-svc can diff field names + types without bringing in JSON Schema's validation surface.

11. **Pause/resume implementation: driver-side control channel vs trigger swap.** Spec recommends the embedded HTTP listener at `spark.ui.port + 100`. Decision needed: is the operational burden of an extra port + endpoint per Spark app worth it vs. just killing + restarting on pause/resume? Recommend: skip the embedded listener for POC. "Pause" stops the job, "Resume" starts it with the same checkpoint. Document the embedded-listener pattern as the prod option for hot pause without restart.

12. **Kafka topic partition count.** Spec shows `partitions: 3, replicationFactor: 3` in the example responses. Decision needed: on a single-broker Kafka container, replication-factor must be 1. Recommend: 3 partitions per topic, replication-factor 1 for POC. Document partitions=3, RF=3 as the prod target.

---

## 11. Suggested directory layout for the new POC repo

```
/Users/tishant/Desktop/hilabs_codebase/Datalake POC/
├── README.md                              # POC overview + quickstart
├── DESIGN.md                              # this document
├── .env.example                           # MINIO_ACCESS_KEY, POSTGRES_PASSWORD, etc.
├── .env                                   # gitignored, copied from .env.example
├── .gitignore
├── docker-compose.yml                     # all containers wired together
├── docker-compose.override.local.yml      # local-dev overrides (volume mounts, exposed ports)
├── Makefile                               # shortcuts: make up / down / logs / seed-landing / smoke
│
├── services/
│   ├── producer-svc/
│   │   ├── pom.xml
│   │   ├── Dockerfile
│   │   ├── src/main/java/com/hilabs/lakehouse/producer/
│   │   │   ├── ProducerSvcApplication.java
│   │   │   ├── config/                    # KafkaProducerConfig, S3Config, IcebergCatalogConfig (read-only)
│   │   │   ├── watcher/                   # LandingZoneWatcher (S3 poll + local WatchService)
│   │   │   ├── classifier/                # DatasetClassifier (path + filename → dataset_id)
│   │   │   ├── schema/
│   │   │   │   ├── SchemaEvolutionGuard.java
│   │   │   │   ├── SchemaDiff.java
│   │   │   │   └── SchemaHintLoader.java
│   │   │   ├── pointer/
│   │   │   │   ├── PointerMessage.java    # the canonical envelope record
│   │   │   │   ├── PointerPublisher.java
│   │   │   │   └── PointerAuditWriter.java
│   │   │   └── quarantine/                # QuarantineService for REQUIRES_APPROVAL drops
│   │   ├── src/main/resources/
│   │   │   ├── application.yml
│   │   │   └── log4j2.xml
│   │   └── src/test/java/...
│   │
│   ├── control-plane-api/                 # see § 9.1 for full module layout
│   │   ├── pom.xml                        # parent, packaging=pom
│   │   ├── Dockerfile
│   │   ├── control-plane-api/
│   │   ├── control-plane-domain/
│   │   ├── control-plane-iceberg/
│   │   └── control-plane-contracts/       # shared with producer-svc
│   │
│   └── control-plane-ui/                  # handled by UI scout workflow
│       ├── package.json
│       ├── vite.config.ts
│       ├── src/
│       │   ├── api/                       # generated from control-plane-api OpenAPI
│       │   ├── features/topology/         # DAG view (react-flow + MUI)
│       │   ├── features/tables/           # browser, sample, schema, snapshots
│       │   ├── features/query/            # SQL console + SSE progress
│       │   ├── features/jobs/             # start/stop/pause/restart
│       │   ├── features/ingest/           # pending files, replay, history
│       │   ├── features/kafka/            # topics, peek, lag
│       │   ├── features/metrics/          # throughput/lag/error timeseries (Highcharts)
│       │   ├── features/settings/         # catalog, env, flags, health
│       │   └── app/                       # routing, layout, theme
│       └── Dockerfile
│
├── spark-apps/
│   ├── build.sbt                          # multi-project sbt root
│   ├── project/
│   │   ├── build.properties
│   │   └── plugins.sbt
│   │
│   ├── lakehouse-common/                  # shared LakehouseSession, schema utils, envelope codec
│   │   └── src/main/scala/com/hilabs/lakehouse/common/
│   │       ├── LakehouseSession.scala
│   │       ├── IngestEvent.scala
│   │       ├── SchemaCache.scala
│   │       └── FileFetcher.scala
│   │
│   ├── bronze-ingestor/
│   │   ├── Dockerfile                     # base spark image + this fat-jar
│   │   └── src/main/scala/com/hilabs/lakehouse/bronze/
│   │       ├── BronzeIngestorMain.scala
│   │       ├── BronzeBatchProcessor.scala
│   │       └── readers/                   # CsvInZipReader, ParquetReader
│   │
│   ├── silver-transformer/
│   │   ├── Dockerfile
│   │   └── src/main/scala/com/hilabs/lakehouse/silver/
│   │       ├── SilverPractitionerMain.scala
│   │       ├── SilverPractitionerMerger.scala
│   │       ├── SilverPracticeLocationMain.scala
│   │       ├── SilverEndpointMain.scala
│   │       ├── SilverPaymentMain.scala
│   │       ├── SilverProviderDeactivationEventMain.scala
│   │       └── projection/                # builders for STRUCT / ARRAY<STRUCT> reshape
│   │           ├── TaxonomyArrayBuilder.scala
│   │           ├── OtherIdentifierArrayBuilder.scala
│   │           ├── AddressStructBuilder.scala
│   │           └── ProductSlotArrayBuilder.scala
│   │
│   ├── gold-transformer/
│   │   ├── Dockerfile
│   │   └── src/main/scala/com/hilabs/lakehouse/gold/
│   │       ├── GoldProvider360Main.scala
│   │       ├── GoldPaymentSummaryByProviderYearMain.scala
│   │       ├── GoldProviderDensityByCountySpecialtyMain.scala
│   │       ├── GoldPaymentVelocityTimeseriesMain.scala
│   │       ├── GoldProviderMlFeaturesDailyBatch.scala
│   │       └── udf/                       # specialty_bucket, zip_to_county_fips
│   │
│   └── maintenance-job/
│       ├── Dockerfile
│       └── src/main/scala/com/hilabs/lakehouse/maintenance/
│           └── MaintenanceJobMain.scala
│
├── schemas/
│   ├── pointer-message/
│   │   └── pointer-message.v1.schema.json # JSON Schema for ingest.events.* values
│   ├── nppes_npi/
│   │   ├── v2026-06.json                  # Spark StructType JSON (330 cols)
│   │   └── v2026-06.metadata.json         # human-readable column descriptions
│   ├── nppes_othername/
│   │   └── v2026-06.json
│   ├── nppes_pracloc/
│   │   └── v2026-06.json
│   ├── nppes_endpoint/
│   │   └── v2026-06.json
│   ├── nppes_deactivation/
│   │   └── v2026-06.json
│   ├── nppes_npi_weekly_delta/
│   │   └── v2026-06.json
│   ├── dac_national/
│   │   └── v2026-06.json
│   ├── op_general_payments/
│   │   └── v2024.json                     # PY2024 schema
│   └── README.md                          # how schema-hint files are produced
│
├── landing/                               # local mount → MinIO landing bucket
│   ├── incoming/                          # operator drops files here
│   │   ├── nppes/
│   │   │   ├── 2026-05/
│   │   │   │   └── NPPES_Data_Dissemination_May_2026.zip   # already populated
│   │   │   └── 2026-06/
│   │   │       └── NPPES_Data_Dissemination_June_2026.zip
│   │   ├── dac/
│   │   │   └── 2026-06-01/DAC_NationalDownloadableFile.csv
│   │   └── openpayments/
│   │       └── 2024/
│   │           ├── OP_DTL_GNRL_PGYR2024_P*.csv             # already populated
│   │           └── PGYR2024_README.txt
│   ├── quarantine/                        # schema-review parked drops
│   └── README.md                          # how to drop a file + dataset naming convention
│
└── infra/
    ├── minio/
    │   ├── init-buckets.sh                # mc mb warehouse, mc mb landing, mc policy
    │   └── README.md
    ├── postgres/
    │   ├── 00_create_dbs.sql              # iceberg_catalog, control_plane_meta
    │   ├── 01_iceberg_catalog_locks.sql   # JdbcLockManager table + indexes
    │   ├── 02_control_plane_tables.sql    # query_audit, replay_audit, control_plane_audit,
    │   │                                   # recovery_events, warehouse_usage,
    │   │                                   # silver_schema_change_log, ingest_history
    │   └── 03_pgbouncer.ini               # transaction pooling for control-plane-api + Trino
    ├── kafka/
    │   ├── init-topics.sh                 # creates ingest.events.{nppes,dac,openpayments} +
    │   │                                   # control.events.{schema_review,recovery,cost_alerts}
    │   └── topic-configs.json             # per-topic retention / partitions / replication
    ├── trino/
    │   ├── catalog/
    │   │   └── iceberg.properties         # JDBC catalog, S3FileIO, MinIO endpoint
    │   ├── config.properties
    │   ├── jvm.config
    │   ├── node.properties
    │   └── log.properties
    ├── spark/
    │   ├── spark-defaults.conf            # base S3A, Iceberg, streaming defaults
    │   ├── log4j2.xml                     # writes /var/log/spark/<appId>/driver.log
    │   ├── master/Dockerfile
    │   ├── worker/Dockerfile
    │   └── submit/                        # spark-submit wrappers used by control-plane-api
    │       ├── submit-bronze-ingestor.sh
    │       ├── submit-silver-practitioner.sh
    │       └── ...
    ├── topology/
    │   └── topology.yaml                  # loaded by control-plane-api on boot
    └── grafana/                           # optional, future
        └── dashboards/
            └── lakehouse-overview.json
```

**Notes on the layout choices:**

- `services/control-plane-ui/` is intentionally left as a placeholder in this tree because the UI is being designed in parallel by the UI scout workflow against the OpenAPI 3 spec emitted by `control-plane-api`. The directory exists so docker-compose can reference it.
- `landing/` is a local-dev convenience: in docker-compose it is bind-mounted into the MinIO container under `/data/landing` AND into the producer-svc container at `/landing` so `producer-svc` can use a local `WatchService` for instant detection (the prod path is S3 EventBridge → SQS as documented in 9.4).
- `schemas/` is the SSOT for both the producer-svc schema-hint URIs and Spark's `StructType.fromJson(...)` in the bronze-ingestor. Pointer messages reference these by URI; the Spark `SchemaCache` fetches once per dataset_version and caches.
- `spark-apps/` is sbt-multi-project so `lakehouse-common` is a published library inside the repo and the four app modules depend on it. Each module assembles its own fat-jar via `sbt-assembly` and ships in its own image.
- `infra/postgres/02_control_plane_tables.sql` holds the meta-DB tables referenced throughout the design (query_audit, replay_audit, control_plane_audit, recovery_events, warehouse_usage, silver_schema_change_log, ingest_history). Co-locating them with the Iceberg catalog DB in one Postgres instance keeps the POC simple; prod can split them.
- `infra/topology/topology.yaml` is the static DAG definition consumed by `PipelineTopologyService` at boot. Operators edit this file (or the future control-plane-ui editor) to register new jobs.
- `Makefile` targets at minimum: `up`, `down`, `logs SERVICE=`, `seed-landing` (copies sample files into `landing/incoming/`), `smoke` (queries bronze.nppes_npi via Trino to confirm end-to-end), `compact TABLE=` (runs the maintenance-job once), `tag TABLE= NAME=` (creates an Iceberg tag).

This layout gives every locked decision a concrete home, separates language-runtime concerns at the top level (Java services vs Scala Spark apps vs React UI vs infra YAML/SQL), and keeps the landing zone + schemas adjacent to the rest of the repo so the POC can be cloned and brought up end-to-end with `make up && make seed-landing && make smoke`.