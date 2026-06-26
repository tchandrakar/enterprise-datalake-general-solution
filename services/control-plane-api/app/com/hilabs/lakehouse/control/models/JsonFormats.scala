package com.hilabs.lakehouse.control.models

import play.api.libs.json.*
import java.time.Instant

/**
 * play-json instances for every wire model. Two contract details from the old
 * Jackson setup are preserved exactly:
 *
 *  1. `@JsonInclude(NON_NULL)` — `None` fields are OMITTED from the JSON object
 *     (not emitted as `null`). play-json's `OWrites` writes `Option`s as
 *     explicit `null`, so every object writer is post-processed by [[nonNull]]
 *     which prunes the `JsNull` members. Reads stay default (missing ⇒ None).
 *  2. `write-dates-as-timestamps: false` — `Instant` serializes as an ISO-8601
 *     string (the default play-json Instant writer emits epoch-millis, which the
 *     UI does not expect), see [[instantFormat]].
 */
object JsonFormats:

  /** ISO-8601 instant (e.g. "2026-06-26T12:34:56.789Z") — matches Jackson JSR-310. */
  given instantFormat: Format[Instant] = Format(
    Reads.DefaultInstantReads,
    Writes[Instant](i => JsString(i.toString))
  )

  /** Drop every top-level `JsNull` member so `None` fields are omitted (NON_NULL). */
  private def nonNull(o: JsObject): JsObject =
    JsObject(o.fields.filterNot(_._2 == JsNull))

  /** Wrap an `OWrites` to prune nulls — the NON_NULL combinator used everywhere. */
  private def pruned[A](w: OWrites[A]): OWrites[A] =
    OWrites[A](a => nonNull(w.writes(a)))

  // ---- leaf / nested first (referenced by the composites below) -------------

  given Format[TableSummary.ColumnInfo] =
    val base = Json.format[TableSummary.ColumnInfo]
    Format(base, pruned(base))

  given Format[Topology.TableRef] = Json.format[Topology.TableRef]

  given Format[Topology.TopologyNode] =
    val base = Json.format[Topology.TopologyNode]
    Format(base, pruned(base))

  given Format[Topology.TopologyEdge] =
    val base = Json.format[Topology.TopologyEdge]
    Format(base, pruned(base))

  given Format[Topology] =
    val base = Json.format[Topology]
    Format(base, pruned(base))

  given Format[TopologyOverlay.OverlayNode] =
    val base = Json.format[TopologyOverlay.OverlayNode]
    Format(base, pruned(base))

  given Format[TopologyOverlay.OverlayEdge] =
    val base = Json.format[TopologyOverlay.OverlayEdge]
    Format(base, pruned(base))

  given Format[TopologyOverlay] =
    val base = Json.format[TopologyOverlay]
    Format(base, pruned(base))

  given Format[QueryResponse.ColumnMeta] = Json.format[QueryResponse.ColumnMeta]

  given Format[KafkaLag.PartitionLag] =
    val base = Json.format[KafkaLag.PartitionLag]
    Format(base, pruned(base))

  given Format[KafkaLag.GroupLag] =
    val base = Json.format[KafkaLag.GroupLag]
    Format(base, pruned(base))

  given Format[KafkaTopicInfo.PartitionInfo] =
    val base = Json.format[KafkaTopicInfo.PartitionInfo]
    Format(base, pruned(base))

  given Format[MetricsSeries.Point] =
    val base = Json.format[MetricsSeries.Point]
    Format(base, pruned(base))

  given Format[TransformDefinition.Source] =
    val base = Json.format[TransformDefinition.Source]
    Format(base, pruned(base))

  given Format[TransformDefinition.Column] =
    val base = Json.format[TransformDefinition.Column]
    Format(base, pruned(base))

  // ---- composites -----------------------------------------------------------

  given Format[ApiError] =
    val base = Json.format[ApiError]
    Format(base, pruned(base))

  given Format[BatchSummary] =
    val base = Json.format[BatchSummary]
    Format(base, pruned(base))

  given Format[CatalogInfo] =
    val base = Json.format[CatalogInfo]
    Format(base, pruned(base))

  given Format[ErrorEntry] =
    val base = Json.format[ErrorEntry]
    Format(base, pruned(base))

  given Format[EventDto] =
    val base = Json.format[EventDto]
    Format(base, pruned(base))

  given Format[EventSummaryDto] =
    val base = Json.format[EventSummaryDto]
    Format(base, pruned(base))

  given Format[JobAction] =
    val base = Json.format[JobAction]
    Format(base, pruned(base))

  given Format[JobInfo] =
    val base = Json.format[JobInfo]
    Format(base, pruned(base))

  given Format[KafkaLag] =
    val base = Json.format[KafkaLag]
    Format(base, pruned(base))

  given Format[KafkaMessage] =
    val base = Json.format[KafkaMessage]
    Format(base, pruned(base))

  given Format[KafkaTopicInfo] =
    val base = Json.format[KafkaTopicInfo]
    Format(base, pruned(base))

  given Format[MetricsSeries] =
    val base = Json.format[MetricsSeries]
    Format(base, pruned(base))

  given Format[NodeLogs] =
    val base = Json.format[NodeLogs]
    Format(base, pruned(base))

  given Format[NodeStatus] =
    val base = Json.format[NodeStatus]
    Format(base, pruned(base))

  given Format[PendingFile] =
    val base = Json.format[PendingFile]
    Format(base, pruned(base))

  given Format[QueryRequest] =
    val base = Json.format[QueryRequest]
    Format(base, pruned(base))

  given Format[QueryResponse] =
    val base = Json.format[QueryResponse]
    Format(base, pruned(base))

  given Format[ReplayRequest] =
    val base = Json.format[ReplayRequest]
    Format(base, pruned(base))

  given Format[SchemaHistoryEntry] =
    val base = Json.format[SchemaHistoryEntry]
    Format(base, pruned(base))

  given Format[Settings] =
    val base = Json.format[Settings]
    Format(base, pruned(base))

  given Format[SnapshotEntry] =
    val base = Json.format[SnapshotEntry]
    Format(base, pruned(base))

  given Format[StreamingProgressEvent] =
    val base = Json.format[StreamingProgressEvent]
    Format(base, pruned(base))

  given Format[TableSummary] =
    val base = Json.format[TableSummary]
    Format(base, pruned(base))

  given Format[TransformDefinition] =
    val base = Json.format[TransformDefinition]
    Format(base, pruned(base))
