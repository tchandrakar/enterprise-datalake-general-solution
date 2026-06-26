package com.hilabs.lakehouse.control.models

import java.time.Instant
import play.api.libs.json.JsValue

/**
 * Wire models for control-plane-api — a 1:1 Scala-3 port of the Java records
 * under `com.hilabs.lakehouse.control.model`. camelCase field names are the wire
 * contract shared with the React UI and the Spark engine; `Option` fields are
 * the `@JsonInclude(NON_NULL)` ones (omitted from JSON when `None`, see
 * [[JsonFormats]]). play-json `Format`/`Reads`/`Writes` instances live in
 * [[JsonFormats]].
 */

/** Common error envelope returned by the error handler (was model.ApiError). */
final case class ApiError(
    ts: Instant,
    status: Int,
    error: String,
    code: String,
    message: String,
    path: Option[String],
    details: Option[Map[String, JsValue]]
)

final case class BatchSummary(
    nodeId: String,
    batchId: Option[String],
    startedAt: Option[Instant],
    finishedAt: Option[Instant],
    inputRows: Option[Long],
    outputRows: Option[Long],
    durationMs: Option[Long],
    /** OK | FAILED | RUNNING */
    state: String,
    errorMessage: Option[String]
)

final case class CatalogInfo(
    name: String,
    `type`: String, // jdbc
    warehouse: String,
    namespaces: List[String],
    tableCount: Option[Int],
    icebergVersion: String,
    jdbcUrl: String // catalog DB URL, password redacted
)

final case class ErrorEntry(
    nodeId: String,
    ts: Option[Instant],
    /** ERROR | WARN | FATAL */
    level: String,
    message: Option[String],
    stackTrace: Option[String]
)

/** One row in the unified activity feed (GET /api/v1/events). */
final case class EventDto(
    id: String,
    ts: Option[Instant],
    `type`: String,
    severity: String,
    category: String,
    node: Option[String],
    datasetId: Option[String],
    table: Option[String],
    title: String,
    detail: String,
    dedupeKey: String
)

/** Roll-up of the activity feed (GET /api/v1/events/summary). */
final case class EventSummaryDto(
    since: Option[String],
    total: Long,
    counts: Map[String, Long],
    latestTs: Option[Instant]
)

/** Job action request + response (POST /api/v1/jobs/{id}/{action}). */
final case class JobAction(
    action: String, // start | stop | pause | restart | checkpoint-reset
    reason: Option[String],
    submittedBy: Option[String],
    args: Option[Map[String, JsValue]],
    resultStatus: Option[String],
    submissionId: Option[String],
    ts: Option[Instant],
    message: Option[String]
):
  /** Same action stamped with a result (mirrors Java JobAction#withResult). */
  def withResult(resultStatus: String, submissionId: Option[String], message: String): JobAction =
    copy(resultStatus = Some(resultStatus), submissionId = submissionId,
      ts = Some(Instant.now()), message = Some(message))

object JobAction:
  /** A bare action with everything-else empty. */
  def of(action: String, reason: Option[String] = None, submittedBy: Option[String] = None,
         args: Map[String, JsValue] = Map.empty): JobAction =
    JobAction(action, reason, submittedBy, Some(args), None, None, None, None)

final case class JobInfo(
    id: String,
    name: String,
    /** SERVICE | SPARK_STREAMING | SPARK_BATCH */
    kind: String,
    mainClass: Option[String],
    description: Option[String],
    state: String,
    submissionId: Option[String],
    applicationId: Option[String],
    submittedAt: Option[Instant],
    startedAt: Option[Instant],
    finishedAt: Option[Instant],
    sparkMasterUrl: Option[String],
    driverHost: Option[String],
    lastError: Option[String],
    extra: Option[Map[String, JsValue]]
)

final case class KafkaLag(
    topic: String,
    totalLag: Option[Long],
    consumerGroups: List[KafkaLag.GroupLag]
)

object KafkaLag:
  final case class GroupLag(
      groupId: String,
      state: String,
      totalLag: Option[Long],
      partitions: List[PartitionLag]
  )

  final case class PartitionLag(
      partition: Int,
      committedOffset: Option[Long],
      endOffset: Option[Long],
      lag: Option[Long]
  )

final case class KafkaMessage(
    topic: String,
    partition: Int,
    offset: Long,
    timestamp: Option[Instant],
    key: Option[String],
    value: Option[JsValue],
    headers: Map[String, String]
)

final case class KafkaTopicInfo(
    name: String,
    partitions: Option[Int],
    replicationFactor: Option[Int],
    configs: Map[String, String],
    partitionDetails: List[KafkaTopicInfo.PartitionInfo],
    totalMessages: Option[Long],
    earliestOffset: Option[Long],
    latestOffset: Option[Long]
)

object KafkaTopicInfo:
  final case class PartitionInfo(
      partition: Int,
      leader: Option[Int],
      replicas: List[Int],
      inSyncReplicas: List[Int],
      earliestOffset: Option[Long],
      latestOffset: Option[Long]
  )

final case class MetricsSeries(
    nodeId: String,
    metric: String,
    from: Option[Instant],
    to: Option[Instant],
    points: List[MetricsSeries.Point]
)

object MetricsSeries:
  final case class Point(ts: Option[Instant], value: Option[Double])

/** Tail of a node's process logs (GET /pipeline/nodes/{id}/logs). */
final case class NodeLogs(
    nodeId: String,
    source: Option[String],
    lines: List[String],
    note: Option[String]
)

object NodeLogs:
  def of(nodeId: String, source: String, lines: List[String]): NodeLogs =
    NodeLogs(nodeId, Option(source), if lines == null then List.empty else lines, None)

  def unavailable(nodeId: String, source: String, note: String): NodeLogs =
    NodeLogs(nodeId, Option(source), List.empty, Some(note))

/** Live status overlay for a single topology node. */
final case class NodeStatus(
    nodeId: String,
    state: String,
    rowsPerSec: Option[Double],
    lagSeconds: Option[Double],
    rowCount: Option[Long],
    lastSnapshotId: Option[Long],
    lastUpdated: Option[Instant],
    batchCount: Option[Long],
    errorCount: Option[Long],
    details: Option[Map[String, JsValue]]
)

object NodeStatus:
  def unknown(nodeId: String): NodeStatus =
    NodeStatus(nodeId, "UNKNOWN", None, None, None, None, None, None, None, None)

final case class PendingFile(
    path: String,
    fileName: String,
    sizeBytes: Option[Long],
    modifiedAt: Option[Instant],
    /** PENDING | PROCESSING | FAILED */
    state: String,
    detectedDatasetId: Option[String],
    reason: Option[String]
)

final case class QueryRequest(
    sql: String,
    limit: Option[Int],
    timeoutMs: Option[Long],
    /** Optional Trino session catalog override (defaults to 'lakehouse'). */
    catalog: Option[String],
    /** Optional default schema (defaults to 'bronze'). */
    schema: Option[String],
    /** Optional Iceberg time-travel hints (also accepted by /query/time-travel). */
    asOfSnapshotId: Option[Long],
    asOfTimestamp: Option[String]
)

final case class QueryResponse(
    queryId: String,
    /** PENDING | RUNNING | FINISHED | FAILED | CANCELLED */
    state: String,
    startedAt: Option[Instant],
    finishedAt: Option[Instant],
    durationMs: Option[Long],
    rowCount: Option[Int],
    truncated: Option[Boolean],
    columns: List[QueryResponse.ColumnMeta],
    /** List of column-aligned rows. Each row is a list of JSON values. */
    rows: List[List[JsValue]],
    errorMessage: Option[String],
    sqlExecuted: Option[String]
)

object QueryResponse:
  final case class ColumnMeta(name: String, `type`: String)

final case class ReplayRequest(
    /** Source dataset_id (e.g. "nppes_npi_monthly"). */
    datasetId: String,
    /** Either an existing eventId to re-emit, or the s3 path to a new payload. */
    eventId: Option[String],
    s3Path: Option[String],
    datasetVersion: Option[String],
    /** full_snapshot | delta | append */
    ingestMode: Option[String],
    reason: Option[String],
    requestedBy: Option[String]
)

final case class SchemaHistoryEntry(
    schemaId: Option[Int],
    current: Option[Boolean],
    columns: List[TableSummary.ColumnInfo],
    identifierFields: List[String]
)

final case class Settings(
    app: String,
    version: String,
    profile: String,
    pollIntervalMs: Option[Int],
    queryMaxRows: Option[Int],
    kafkaTopics: List[String],
    namespaces: List[String],
    services: Map[String, String]
)

final case class SnapshotEntry(
    snapshotId: Option[Long],
    parentSnapshotId: Option[Long],
    committedAt: Option[Instant],
    operation: Option[String],
    addedRecords: Option[Long],
    deletedRecords: Option[Long],
    totalRecords: Option[Long],
    addedFiles: Option[Long],
    deletedFiles: Option[Long],
    totalFiles: Option[Long],
    summary: Map[String, String]
)

/** Subset of a Spark StreamingQueryProgress the Spark apps POST. */
final case class StreamingProgressEvent(
    nodeId: Option[String],
    queryId: Option[String],
    runId: Option[String],
    batchId: Option[Long],
    ts: Option[Instant],
    inputRowsPerSecond: Option[Double],
    processedRowsPerSecond: Option[Double],
    numInputRows: Option[Long],
    batchDurationMs: Option[Long],
    lagSeconds: Option[Double],
    rowCount: Option[Long],
    lastSnapshotId: Option[Long],
    state: Option[String],
    errorMessage: Option[String],
    sources: Option[Map[String, JsValue]],
    sink: Option[Map[String, JsValue]]
)

final case class TableSummary(
    namespace: String,
    name: String,
    location: Option[String],
    format: Option[String], // CoW | MoR
    columns: List[TableSummary.ColumnInfo],
    partitionFields: List[String],
    currentSnapshotId: Option[Long],
    lastUpdated: Option[Instant],
    rowCount: Option[Long],
    fileCount: Option[Long],
    totalSizeBytes: Option[Long],
    properties: Map[String, String]
)

object TableSummary:
  final case class ColumnInfo(
      id: Int,
      name: String,
      `type`: String,
      required: Boolean,
      doc: Option[String]
  )

/** DAG envelope returned by GET /api/v1/pipeline/topology. */
final case class Topology(
    version: Option[String],
    name: Option[String],
    description: Option[String],
    layers: List[String],
    nodes: List[Topology.TopologyNode],
    edges: List[Topology.TopologyEdge]
)

object Topology:
  final case class TopologyNode(
      id: String,
      label: Option[String],
      kind: Option[String],
      layer: Option[String],
      icon: Option[String],
      jobId: Option[String],
      `type`: Option[String],
      containerName: Option[String],
      sparkUiUrl: Option[String],
      topic: Option[String],
      table: Option[TableRef],
      datasets: Option[List[String]],
      meta: Option[Map[String, JsValue]]
  )

  final case class TopologyEdge(
      id: Option[String],
      source: String,
      target: String,
      label: Option[String]
  )

  final case class TableRef(namespace: String, name: String)

/** User-authored DAG overlay (PUT /api/v1/pipeline/topology/custom). */
final case class TopologyOverlay(
    addedNodes: List[TopologyOverlay.OverlayNode],
    removedNodeIds: List[String],
    renamed: Map[String, String],
    addedEdges: List[TopologyOverlay.OverlayEdge],
    removedEdgeIds: List[String],
    /** Set on reads; epoch-millis of the last upsert (None when never saved). */
    updatedAt: Option[Long]
):
  def isEmpty: Boolean =
    addedNodes.isEmpty && removedNodeIds.isEmpty && renamed.isEmpty &&
      addedEdges.isEmpty && removedEdgeIds.isEmpty

  def withUpdatedAt(ts: Option[Long]): TopologyOverlay = copy(updatedAt = ts)

object TopologyOverlay:
  def empty: TopologyOverlay =
    TopologyOverlay(List.empty, List.empty, Map.empty, List.empty, List.empty, None)

  final case class OverlayNode(
      id: String,
      label: Option[String],
      kind: Option[String],
      layer: Option[String],
      icon: Option[String],
      `type`: Option[String],
      meta: Option[Map[String, JsValue]]
  )

  final case class OverlayEdge(
      id: String,
      source: String,
      target: String,
      label: Option[String]
  )

/** No-code silver/gold transform spec (POST/PUT /api/v1/transform-definitions). */
final case class TransformDefinition(
    id: Option[String],
    /** 'silver' | 'gold' */
    layer: Option[String],
    /** namespace.table (no catalog), namespace must equal layer. */
    targetTable: Option[String],
    sources: List[TransformDefinition.Source],
    /** Grouping grain (qualified column refs); empty ⇒ no GROUP BY. */
    grain: List[String],
    columns: List[TransformDefinition.Column],
    /** Subset of Column.name used as MERGE match keys. */
    mergeKeys: List[String],
    /** merge | append (defaults to merge when None). */
    writeMode: Option[String],
    /** Optional row filter (SQL boolean expression); None ⇒ no WHERE. */
    filter: Option[String],
    enabled: Option[Boolean],
    /** Set on reads; epoch-millis of the last upsert (None when never saved). */
    updatedAt: Option[Long]
):
  def withUpdatedAt(ts: Option[Long]): TransformDefinition = copy(updatedAt = ts)
  def withId(newId: String): TransformDefinition = copy(id = Some(newId))

object TransformDefinition:
  final case class Source(
      table: Option[String],
      alias: Option[String],
      primary: Option[Boolean],
      joinType: Option[String],
      joinExpr: Option[String]
  )

  final case class Column(
      name: Option[String],
      `type`: Option[String],
      nullable: Option[Boolean],
      expr: Option[String],
      agg: Option[String]
  )
