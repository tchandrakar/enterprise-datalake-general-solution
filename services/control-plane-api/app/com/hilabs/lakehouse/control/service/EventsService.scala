package com.hilabs.lakehouse.control.service

import com.hilabs.audit.{AuditEvent, AuditService}
import com.hilabs.lakehouse.control.models.{EventDto, EventSummaryDto}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.libs.json.{JsValue, Json}

import java.time.{Instant, OffsetDateTime, ZoneOffset}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext}

/** Unified, newest-first activity feed (was Java `EventsService`). */
trait EventsService:
  def recentEvents(since: Option[Instant], types: Option[List[String]], limit: Int): List[EventDto]
  def summarize(since: Option[Instant], types: Option[List[String]]): EventSummaryDto

object EventsService:
  val PerSourceLimit = 500

/**
 * Coalesces six audit sources into one [[EventDto]] stream:
 *  - `audit.audit_event` via [[AuditService.recentEvents]] (the canonical helper)
 *  - `audit.batch_history` (COMPLETED/OK commits + FAILED), `dlq_events`,
 *    `schema_evolution`, `job_lifecycle`, `replay_log` via [[AuditFeedRepository]].
 *
 * Read-only; never writes. When audit is disabled the feed degrades to whatever
 * `recentEvents` returns (also empty) and never fails.
 */
@Singleton
class EventsServiceImpl @Inject() (
    audit: AuditService,
    feed: AuditFeedRepository
)(using ec: ExecutionContext) extends EventsService:
  import EventsService.PerSourceLimit

  private val log = LoggerFactory.getLogger(classOf[EventsServiceImpl])
  private val ReadTimeout = 15.seconds

  override def recentEvents(since: Option[Instant], types: Option[List[String]], limit: Int): List[EventDto] =
    val from = since.map(_.atOffset(ZoneOffset.UTC))
      .getOrElse(OffsetDateTime.now(ZoneOffset.UTC).minusHours(1))
    val typeFilter = types.filter(_.nonEmpty).map(_.toSet)

    val merged =
      fromAuditEvents(from) ++ fromBatchCompletions(from) ++ fromDlq(from) ++
        fromSchemaEvolution(from) ++ fromJobLifecycle(from) ++ fromReplayLog(from)

    val filtered = merged.filter(e => typeFilter.forall(_.contains(e.`type`)))
    // newest first; events with no ts sort last.
    val sorted = filtered.sortBy(_.ts.map(_.toEpochMilli))(Ordering.Option[Long].reverse)
    val capped = math.max(1, math.min(limit, PerSourceLimit * 2))
    sorted.take(capped)

  override def summarize(since: Option[Instant], types: Option[List[String]]): EventSummaryDto =
    val events = recentEvents(since, types, PerSourceLimit * 2)
    val counts = scala.collection.mutable.LinkedHashMap("error" -> 0L, "success" -> 0L, "warning" -> 0L, "info" -> 0L)
    events.foreach { e =>
      val category = Option(e.category).filter(_.nonEmpty).getOrElse("info")
      val key = if counts.contains(category) then category else "info"
      counts.update(key, counts(key) + 1)
    }
    val latestTs = events.headOption.flatMap(_.ts)
    EventSummaryDto(since.map(_.toString), events.size.toLong, counts.toMap, latestTs)

  // ---- audit.audit_event (via the canonical AuditService read helper) -------

  private def fromAuditEvents(from: OffsetDateTime): List[EventDto] =
    val rows: Seq[AuditEvent] =
      try Await.result(audit.recentEvents(Some(from), Seq.empty), ReadTimeout)
      catch case e: Exception => log.warn("events: audit_event read failed: {}", e.toString); Seq.empty
    rows.toList.flatMap { r =>
      val typ = mapEventType(r.eventType, r.severity)
      if "BATCH_COMMITTED".equalsIgnoreCase(r.eventType) then None
      else
        val payload = r.payload.flatMap(parseJson)
        val node = firstNonBlank(r.serviceName, r.tableName.orNull, r.datasetId.orNull)
        val severity = severityOrInfo(r.severity)
        val id = "ae:" + r.eventId.map(_.toString).getOrElse(node.getOrElse("") + ":" + r.eventTs.map(_.toString).getOrElse(""))
        Some(EventDto(
          id, instant(r.eventTs), typ, severity, categoryFor(typ, severity),
          node, r.datasetId, r.tableName,
          titleForEvent(r, typ, node), detailForEvent(r, payload), id))
    }

  private[service] def mapEventType(eventType: String, severity: String): String =
    if isError(severity) then "error"
    else
      val t = Option(eventType).getOrElse("").toLowerCase
      if t.contains("dlq") || t.contains("dead_letter") then "dlq"
      else if t.contains("schema") then "schema_evolution"
      else if t.contains("replay") then "replay"
      else if t.contains("job") || t.contains("lifecycle") then "job_lifecycle"
      else if t.contains("maintenance") || t.contains("compaction") || t.contains("expire")
        || t.contains("rewrite") || t.contains("optimize") || t.contains("vacuum") then "maintenance"
      else if t.contains("gold") then "gold_commit"
      else if t.contains("silver") then "silver_commit"
      else if t.contains("bronze") then "bronze_commit"
      else "maintenance"

  // ---- audit.batch_history --------------------------------------------------

  private def fromBatchCompletions(from: OffsetDateTime): List[EventDto] =
    feed.batchCompletions(from).toList.map { case (service, query, batchId, endedTs, rowsIn, rowsOut, snapshot, status, error) =>
      val ended = AuditFeedRepository.instant(endedTs)
      val layer = medallionLayer(service, query)
      val node = firstNonBlank(service, query)
      val id = s"bh:$service:$query:$batchId"
      if status.exists(_.equalsIgnoreCase("FAILED")) then
        val detail = error.filter(_.trim.nonEmpty).map(truncate(_, 200)).getOrElse("batch failed")
        EventDto(id, ended, "error", "ERROR", "error", node, None, Some(query),
          s"${capitalize(layer)} commit failed · ${node.getOrElse("")}", detail, id)
      else
        val typ = layer match
          case "gold" => "gold_commit"
          case "silver" => "silver_commit"
          case _ => "bronze_commit"
        val rows = rowsOut.orElse(rowsIn)
        val detail = rows.map(r => formatRows(r) + " rows committed").getOrElse("batch committed") +
          snapshot.filter(_.trim.nonEmpty).map(s => " · snapshot " + s).getOrElse("")
        EventDto(id, ended, typ, "INFO", categoryFor(typ, "INFO"), node, None, Some(query),
          s"${capitalize(layer)} commit · ${node.getOrElse("")}", detail, id)
    }

  // ---- audit.dlq_events -----------------------------------------------------

  private def fromDlq(from: OffsetDateTime): List[EventDto] =
    feed.dlq(from).toList.map { case (rowId, service, srcTable, resource, naturalKey, errs, eventTs) =>
      val node = firstNonBlank(service.orNull, srcTable.orNull, resource.orNull)
      val detail = "rejected" +
        resource.map(" " + _).getOrElse("") +
        naturalKey.map(k => s" [$k]").getOrElse("") +
        errs.filter(_.trim.nonEmpty).map(e => ": " + truncate(e, 160)).getOrElse("")
      val id = "dlq:" + rowId
      EventDto(id, AuditFeedRepository.instant(eventTs), "dlq", "WARN", categoryFor("dlq", "WARN"),
        node, None, srcTable, s"DLQ · ${node.getOrElse("")}", detail, id)
    }

  // ---- audit.schema_evolution -----------------------------------------------

  private def fromSchemaEvolution(from: OffsetDateTime): List[EventDto] =
    feed.schemaEvolution(from).toList.map { case (rowId, table, change, column, oldType, newType, _, eventTs) =>
      val sb = new StringBuilder()
      sb.append(change.map(_.toLowerCase).getOrElse("schema change"))
      column.foreach(c => sb.append(" ").append(c): Unit)
      if oldType.isDefined || newType.isDefined then
        sb.append(" (").append(oldType.getOrElse("?")).append(" → ").append(newType.getOrElse("?")).append(")"): Unit
      val id = "se:" + rowId
      EventDto(id, AuditFeedRepository.instant(eventTs), "schema_evolution", "WARN",
        categoryFor("schema_evolution", "WARN"), table, None, table,
        s"Schema change · ${table.getOrElse("")}", sb.toString, id)
    }

  // ---- audit.job_lifecycle --------------------------------------------------

  private def fromJobLifecycle(from: OffsetDateTime): List[EventDto] =
    feed.jobLifecycle(from).toList.map { case (rowId, jobId, action, actor, outcome, detailCol, eventTs) =>
      val failed = outcome.exists(o => o.equalsIgnoreCase("FAILED") || o.equalsIgnoreCase("ERROR"))
      val sb = new StringBuilder()
      sb.append(action.map(_.toLowerCase).getOrElse("action"))
      actor.foreach(a => sb.append(" by ").append(a))
      outcome.foreach(o => sb.append(" → ").append(o.toLowerCase))
      detailCol.filter(_.trim.nonEmpty).foreach(d => sb.append(" · ").append(truncate(d, 120)))
      val typ = if failed then "error" else "job_lifecycle"
      val severity = if failed then "ERROR" else "INFO"
      val id = "jl:" + rowId
      EventDto(id, AuditFeedRepository.instant(eventTs), typ, severity, categoryFor(typ, severity),
        jobId, None, None, s"${capitalize(action.getOrElse(""))} · ${jobId.getOrElse("")}", sb.toString, id)
    }

  // ---- audit.replay_log -----------------------------------------------------

  private def fromReplayLog(from: OffsetDateTime): List[EventDto] =
    feed.replayLog(from).toList.map { case (rowId, datasetId, ingestMode, actor, outcome, eventTs) =>
      val failed = outcome.exists(o => o.equalsIgnoreCase("FAILED") || o.equalsIgnoreCase("ERROR"))
      val node = firstNonBlank(datasetId.orNull, actor.orNull)
      val sb = new StringBuilder("replay")
      ingestMode.filter(_.trim.nonEmpty).foreach(m => sb.append(" (").append(m.toLowerCase).append(")"))
      actor.foreach(a => sb.append(" by ").append(a))
      outcome.foreach(o => sb.append(" → ").append(o.toLowerCase))
      val id = "rp:" + rowId
      EventDto(id, AuditFeedRepository.instant(eventTs), "replay", if failed then "ERROR" else "INFO",
        replayCategory(outcome.orNull), node, datasetId, None,
        s"Replay · ${node.getOrElse("dataset")}", sb.toString, id)
    }

  // ---- category + dedupe derivation -----------------------------------------

  private[service] def categoryFor(typ: String, severity: String): String =
    if isError(severity) then "error"
    else
      Option(typ).getOrElse("").toLowerCase match
        case "error" => "error"
        case "bronze_commit" | "silver_commit" | "gold_commit" => "success"
        case "dlq" | "schema_evolution" => "warning"
        case _ => "info"

  private[service] def replayCategory(outcome: String): String =
    if outcome == null || outcome.isBlank then "info"
    else
      outcome.toUpperCase match
        case "FAILED" | "ERROR" => "error"
        case "PUBLISHED" | "REPLAYED" | "COMPLETED" | "OK" => "success"
        case _ => "info"

  // ---- mapping helpers ------------------------------------------------------

  private def titleForEvent(r: AuditEvent, typ: String, node: Option[String]): String =
    if "error" == typ then "Error · " + node.getOrElse(r.eventType)
    else
      val pretty = typ match
        case "bronze_commit" => "Bronze commit"
        case "silver_commit" => "Silver commit"
        case "gold_commit" => "Gold commit"
        case "maintenance" => "Maintenance"
        case "schema_evolution" => "Schema change"
        case "dlq" => "DLQ"
        case "replay" => "Replay"
        case "job_lifecycle" => "Job"
        case _ => humanize(r.eventType)
      node.map(n => pretty + " · " + n).getOrElse(pretty)

  private def detailForEvent(r: AuditEvent, payload: Option[JsValue]): String =
    payload match
      case Some(p) =>
        (p \ "error").asOpt[JsValue].map(v => truncate(jsonStr(v), 200))
          .orElse((p \ "message").asOpt[JsValue].map(v => truncate(jsonStr(v), 200)))
          .orElse(
            (p \ "rowsOut").asOpt[JsValue].orElse((p \ "rows").asOpt[JsValue]).map(v => jsonStr(v) + " rows"))
          .getOrElse(humanize(r.eventType))
      case None => humanize(r.eventType)

  private[service] def medallionLayer(service: String, query: String): String =
    val s = Option(service).getOrElse("").toLowerCase
    val q = Option(query).getOrElse("").toLowerCase
    if s.contains("gold") || q.contains("gold") || q.startsWith("gold.") then "gold"
    else if s.contains("silver") || q.contains("silver") || q.startsWith("silver.") then "silver"
    else "bronze"

  private def isError(severity: String): Boolean =
    severity != null && (severity.equalsIgnoreCase("ERROR") || severity.equalsIgnoreCase("FATAL"))

  private def severityOrInfo(severity: String): String =
    if severity == null || severity.isBlank then "INFO" else severity.toUpperCase

  private def firstNonBlank(vals: String*): Option[String] =
    vals.find(v => v != null && !v.isBlank)

  private def humanize(eventType: String): String =
    if eventType == null || eventType.isBlank then "event" else eventType.replace('_', ' ').toLowerCase

  private def capitalize(s: String): String =
    if s == null || s.isBlank then ""
    else
      val lower = s.toLowerCase
      lower.head.toUpper.toString + lower.tail

  private def formatRows(rows: Long): String =
    if rows >= 1_000_000 then f"${rows / 1_000_000.0}%.1fM"
    else if rows >= 1_000 then f"${rows / 1_000.0}%.1fK"
    else rows.toString

  private def truncate(s: String, max: Int): String =
    if s == null then null else if s.length <= max then s else s.substring(0, max) + "…"

  private def parseJson(s: String): Option[JsValue] =
    try Some(Json.parse(s)) catch case _: Exception => None

  /** Render a JSON scalar as plain text (so "rows" prints 123, not "123"). */
  private def jsonStr(v: JsValue): String = v match
    case play.api.libs.json.JsString(s) => s
    case play.api.libs.json.JsNumber(n) => n.bigDecimal.stripTrailingZeros.toPlainString
    case play.api.libs.json.JsBoolean(b) => b.toString
    case other => other.toString

  private def instant(odt: Option[OffsetDateTime]): Option[Instant] = odt.map(_.toInstant)
