package com.hilabs.lakehouse.control.service

import com.hilabs.audit.{AuditService, ErrorRow}
import com.hilabs.lakehouse.control.config.MetricsProps
import com.hilabs.lakehouse.control.models.{BatchSummary, ErrorEntry, MetricsSeries, StreamingProgressEvent}
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.libs.json.Json

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Contract for the in-memory metrics ring buffer + durable batch/error reads. */
trait MetricsService:
  def ingest(ev: StreamingProgressEvent): Unit
  def latest(nodeId: String): Option[StreamingProgressEvent]
  def recentBatches(nodeId: String, limit: Int): List[BatchSummary]
  def recentErrors(nodeId: String, since: Option[Instant]): List[ErrorEntry]
  def series(nodeId: String, metric: String, from: Option[Instant], to: Option[Instant]): MetricsSeries
  /** Latest event per node — used by StatusService to overlay live signals. */
  def snapshot(): Map[String, StreamingProgressEvent]

/**
 * In-memory ring buffer fed from `POST /internal/metrics/progress`. Streaming
 * apps post a Spark `StreamingQueryProgress` snippet per micro-batch; this rolls
 * it into per-node series + batch summaries the UI polls. Each micro-batch is
 * also persisted to `audit.batch_history` (best-effort, fire-and-forget).
 *
 * Port note: the Scala `AuditService` read helpers return `Future`; reads are
 * dispatched from controllers on the bounded-elastic pool, so awaiting them
 * here (short timeout) preserves the Java synchronous read semantics.
 */
@Singleton
class MetricsServiceImpl @Inject() (
    props: MetricsProps,
    audit: AuditService,
    topology: TopologyService
) extends MetricsService:

  private val log = LoggerFactory.getLogger(classOf[MetricsServiceImpl])
  private val ReadTimeout = 10.seconds

  /** nodeId -> ring buffer of progress events (newest at tail). */
  private val ring = new ConcurrentHashMap[String, mutable.ArrayDeque[StreamingProgressEvent]]()
  /** nodeId -> ring buffer of error entries. */
  private val errors = new ConcurrentHashMap[String, mutable.ArrayDeque[ErrorEntry]]()

  private def capacity: Int = props.ringBufferCapacityPerNode

  override def ingest(ev: StreamingProgressEvent): Unit =
    val nodeId = ev.nodeId.orNull
    if ev == null || nodeId == null then
      log.warn("Dropping progress event without nodeId")
    else
      val q = ring.computeIfAbsent(nodeId, _ => mutable.ArrayDeque.empty)
      q.synchronized {
        if q.size >= capacity then q.removeHead(): Unit
        q.append(ev)
      }
      ev.errorMessage.filter(_.trim.nonEmpty).foreach { msg =>
        val e = errors.computeIfAbsent(nodeId, _ => mutable.ArrayDeque.empty)
        e.synchronized {
          if e.size >= capacity then e.removeHead(): Unit
          e.append(ErrorEntry(nodeId, Some(ev.ts.getOrElse(Instant.now())), "ERROR", Some(msg), None))
        }
      }
      persistBatchHistory(ev)

  private def persistBatchHistory(ev: StreamingProgressEvent): Unit =
    ev.batchId.foreach { batchId =>
      val service = auditServiceFor(ev.nodeId.orNull)
      val queryName = ev.queryId.orElse(ev.nodeId).getOrElse(service)
      val endedAt = ev.ts.map(_.atOffset(ZoneOffset.UTC))
      val startedAt =
        for e <- endedAt; d <- ev.batchDurationMs yield e.minusNanos(d * 1_000_000L)
      val failed = ev.errorMessage.exists(_.trim.nonEmpty)
      val status = if failed then "FAILED" else ev.state.getOrElse("OK")
      audit.logBatch(
        service,
        queryName,
        String.valueOf(batchId),
        startedAt,
        endedAt,
        ev.numInputRows,
        ev.numInputRows, // POC: bronze input == output
        status,
        if failed then ev.errorMessage else None,
        None,
        ev.lastSnapshotId.map(String.valueOf)
      )
    }

  /**
   * Resolve a node id to the audit service_name its batches are keyed by:
   * streaming nodes carry jobId = Spark app name = the writer service_name;
   * everything else falls back to the node id itself.
   */
  private def auditServiceFor(nodeId: String): String =
    topology.findNode(nodeId).flatMap(_.jobId).filter(_.trim.nonEmpty).getOrElse(nodeId)

  override def latest(nodeId: String): Option[StreamingProgressEvent] =
    Option(ring.get(nodeId)).flatMap(q => q.synchronized(q.lastOption))

  override def recentBatches(nodeId: String, limit: Int): List[BatchSummary] =
    val service = auditServiceFor(nodeId)
    val rows = await(audit.recentBatches(service, None, math.max(1, limit)), Seq.empty)
    if rows.nonEmpty then
      rows.toList.map { r =>
        BatchSummary(
          nodeId,
          Some(r.batchId),
          r.startedAt.map(_.toInstant),
          r.endedAt.map(_.toInstant),
          r.rowsIn,
          r.rowsOut,
          r.durationMs,
          Option(r.status).getOrElse("OK"),
          r.error
        )
      }
    else recentBatchesFromRing(nodeId, limit)

  private def recentBatchesFromRing(nodeId: String, limit: Int): List[BatchSummary] =
    Option(ring.get(nodeId)) match
      case None => List.empty
      case Some(q) =>
        val snap = q.synchronized(q.toList).reverse
        snap.take(math.max(1, limit)).map { ev =>
          BatchSummary(
            nodeId,
            ev.batchId.map(String.valueOf),
            ev.ts,
            for t <- ev.ts; d <- ev.batchDurationMs yield t.plusMillis(d),
            ev.numInputRows,
            ev.numInputRows, // POC: input == output for bronze
            ev.batchDurationMs,
            ev.state.getOrElse("OK"),
            ev.errorMessage
          )
        }

  override def recentErrors(nodeId: String, since: Option[Instant]): List[ErrorEntry] =
    val service = auditServiceFor(nodeId)
    val sinceOdt = since.map(_.atOffset(ZoneOffset.UTC))
    val rows = await(audit.recentErrors(sinceOdt), Seq.empty)
    val fromAudit = rows.toList
      .filter(r => r.serviceName == null || r.serviceName == service)
      .map { r =>
        ErrorEntry(
          nodeId,
          r.eventTs.map(_.toInstant),
          Option(r.severity).getOrElse("ERROR"),
          Some(errorMessageOf(r)),
          None
        )
      }
    if fromAudit.nonEmpty then fromAudit else recentErrorsFromRing(nodeId, since)

  private def recentErrorsFromRing(nodeId: String, since: Option[Instant]): List[ErrorEntry] =
    Option(errors.get(nodeId)) match
      case None => List.empty
      case Some(q) =>
        val snap = q.synchronized(q.toList)
        since match
          case None => snap
          case Some(s) => snap.filter(e => e.ts.exists(!_.isBefore(s)))

  private def errorMessageOf(r: ErrorRow): String =
    r.payload
      .flatMap(p => (Json.parse(p) \ "error").asOpt[String])
      .getOrElse(r.eventType)

  override def series(nodeId: String, metric: String, from: Option[Instant],
                      to: Option[Instant]): MetricsSeries =
    val nowMinus = Instant.now().minusSeconds(props.defaultWindowMinutes * 60L)
    val lo = from.getOrElse(nowMinus)
    val hi = to.getOrElse(Instant.now())
    val points =
      Option(ring.get(nodeId)) match
        case None => List.empty[MetricsSeries.Point]
        case Some(q) =>
          val snap = q.synchronized(q.toList)
          snap.flatMap { ev =>
            ev.ts match
              case Some(t) if !t.isBefore(lo) && !t.isAfter(hi) =>
                pickMetric(ev, metric).map(v => MetricsSeries.Point(Some(t), Some(v)))
              case _ => None
          }.sortBy(_.ts.map(_.toEpochMilli).getOrElse(0L))
    MetricsSeries(nodeId, metric, Some(lo), Some(hi), points)

  private def pickMetric(ev: StreamingProgressEvent, metric: String): Option[Double] =
    if metric == null then None
    else
      metric.toLowerCase match
        case "rowspersec" | "rps" | "inputrowspersecond" => ev.inputRowsPerSecond
        case "processedrowspersec" => ev.processedRowsPerSecond
        case "lag" | "lagseconds" => ev.lagSeconds
        case "batchduration" | "batchdurationms" => ev.batchDurationMs.map(_.toDouble)
        case "rowcount" => ev.rowCount.map(_.toDouble)
        case "errorrate" => Some(if ev.errorMessage.isEmpty then 0.0 else 1.0)
        case _ => None

  override def snapshot(): Map[String, StreamingProgressEvent] =
    ring.asScala.iterator.flatMap { case (k, q) =>
      q.synchronized(q.lastOption).map(k -> _)
    }.toMap

  private def await[A](f: scala.concurrent.Future[A], fallback: A): A =
    try Await.result(f, ReadTimeout)
    catch case e: Exception =>
      log.warn("audit read failed: {}", e.toString); fallback
