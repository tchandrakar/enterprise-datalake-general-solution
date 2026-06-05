package com.hilabs.lakehouse.common.audit

import java.time.Instant

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{StreamingQueryListener, StreamingQueryProgress}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/**
 * A [[StreamingQueryListener]] that turns every Structured-Streaming
 * `QueryProgress` into one `audit.batch_history` row via [[AuditLogger]].
 *
 * Reusable by every transformer: attach once after building the SparkSession
 * and naming each stream:
 *
 * {{{
 *   val audit = AuditLogger.init()
 *   StreamingAuditListener.attach(spark, audit, serviceName = "silver-patient")
 *   // ...
 *   df.writeStream.queryName("silver_patient").format("iceberg")...
 * }}}
 *
 * Field mapping (`StreamingQueryProgress` -> `audit.batch_history`):
 *   - query_name           = progress.name        (fallback "<anonymous>")
 *   - batch_id             = progress.batchId.toString
 *   - rows_in              = progress.numInputRows
 *   - rows_out             = sink.numOutputRows when Spark reports it (>= 0),
 *                            else falls back to numInputRows
 *   - duration_ms          = progress.durationMs("triggerExecution") when
 *                            present, else the sum of all phase durations
 *   - ended_at             = progress.timestamp parsed as an Instant (the
 *                            trigger's wall-clock); started_at = ended - duration
 *   - status               = "FAILED" if the sink/source reports an error-ish
 *                            description, otherwise "OK"
 *   - source_snapshot_id   = best-effort parse of the Iceberg source endOffset
 *   - committed_snapshot_id= best-effort parse of the Iceberg sink description
 *
 * This listener is deliberately defensive: any exception while extracting
 * fields or logging is swallowed (warn only). A listener must NEVER throw back
 * into Spark's stream-execution thread.
 *
 * Note this is intentionally orthogonal to `Metrics.LakehouseListener` (JMX /
 * in-memory ring buffer). They can both be attached to the same session; this
 * one is the durable Postgres trail, that one is the live gauge surface.
 */
final class StreamingAuditListener(
  audit:       AuditLogger,
  serviceName: String
) extends StreamingQueryListener with StrictLogging {

  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit =
    logger.debug(s"[$serviceName] query started: name=${event.name} id=${event.id} runId=${event.runId}")

  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
    try writeBatchRow(event.progress)
    catch {
      case NonFatal(e) =>
        logger.warn(s"[$serviceName] failed to record batch_history from progress: " +
          s"${e.getClass.getSimpleName}: ${e.getMessage}")
    }
  }

  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = {
    event.exception.foreach { ex =>
      // Surface stream-level failures as a terminal event row too.
      try audit.logEvent(
        serviceName = serviceName,
        eventType   = "stream_terminated",
        severity    = "ERROR",
        datasetId   = None,
        tableName   = None,
        payload     = Map(
          "queryId" -> event.id.toString,
          "runId"   -> event.runId.toString,
          "error"   -> ex
        )
      )
      catch { case NonFatal(e) => logger.warn(s"[$serviceName] failed to log termination: ${e.getMessage}") }
    }
  }

  // ---------------------------------------------------------------------------
  // Internals
  // ---------------------------------------------------------------------------

  private def writeBatchRow(p: StreamingQueryProgress): Unit = {
    val queryName  = Option(p.name).filter(_.nonEmpty).getOrElse("<anonymous>")
    val batchId    = p.batchId.toString
    val rowsIn     = math.max(0L, p.numInputRows)
    val rowsOut    = sinkOutputRows(p).getOrElse(rowsIn)
    val durationMs = triggerDurationMs(p)
    val endedAt    = parseTs(p.timestamp)
    val startedAt  = endedAt.minusMillis(durationMs)
    val status     = if (looksFailed(p)) "FAILED" else "OK"

    audit.logBatch(
      serviceName         = serviceName,
      queryName           = queryName,
      batchId             = batchId,
      startedAt           = startedAt,
      endedAt             = endedAt,
      rowsIn              = rowsIn,
      rowsOut             = rowsOut,
      status              = status,
      error               = None,
      sourceSnapshotId    = sourceSnapshotId(p),
      committedSnapshotId = committedSnapshotId(p)
    )

    logger.debug(s"[$serviceName] batch_history query=$queryName batch=$batchId " +
      s"in=$rowsIn out=$rowsOut durMs=$durationMs status=$status")
  }

  /** Sum of phase durations, preferring the single `triggerExecution` total. */
  private def triggerDurationMs(p: StreamingQueryProgress): Long = {
    val durations: Map[String, Long] =
      Option(p.durationMs).map(_.asScala.toMap.view.mapValues(_.toLong).toMap).getOrElse(Map.empty)
    durations.get("triggerExecution").getOrElse(durations.values.sum).max(0L)
  }

  /** Total output rows across sinks, if Spark reports it (>= 0). */
  private def sinkOutputRows(p: StreamingQueryProgress): Option[Long] =
    Option(p.sink).map(_.numOutputRows).filter(_ >= 0L)

  /** A batch is "failed" if any source/sink description carries an error marker. */
  private def looksFailed(p: StreamingQueryProgress): Boolean = {
    val sinkDesc    = Option(p.sink).flatMap(s => Option(s.description)).getOrElse("")
    val sourceDescs = Option(p.sources).map(_.toIndexedSeq.flatMap(s => Option(s.description))).getOrElse(Seq.empty)
    (sinkDesc +: sourceDescs).exists { d =>
      val low = d.toLowerCase
      low.contains("exception") || low.contains("error")
    }
  }

  /**
   * Best-effort Iceberg source snapshot id. Iceberg's streaming source encodes
   * its end offset as JSON containing a `snapshot_id`; we pull the first source
   * that exposes one, without taking a hard dependency on Iceberg internals.
   */
  private def sourceSnapshotId(p: StreamingQueryProgress): Option[String] =
    Option(p.sources).toSeq.flatMap(_.toIndexedSeq).flatMap { s =>
      Option(s.endOffset).flatMap(extractSnapshotId)
    }.headOption

  /** Best-effort Iceberg committed snapshot id from the sink description/metrics. */
  private def committedSnapshotId(p: StreamingQueryProgress): Option[String] =
    Option(p.sink).flatMap(s => Option(s.description)).flatMap(extractSnapshotId)

  /** Pull a `snapshot_id`/`snapshotId`/`committedSnapshotId` number out of a blob. */
  private def extractSnapshotId(blob: String): Option[String] =
    StreamingAuditListener.SnapshotIdRegex.findFirstMatchIn(blob).map(_.group(1))

  private def parseTs(s: String): Instant =
    try Instant.parse(s)
    catch { case NonFatal(_) => Instant.now() }
}

object StreamingAuditListener extends StrictLogging {

  /**
   * Matches the snapshot id inside any of:
   *   "snapshot_id":123  /  "snapshotId" : 123  /  committedSnapshotId=123
   * (Iceberg uses `snapshot_id` in offsets and `committedSnapshotId` in some
   * sink metrics; we accept both spellings.)
   */
  private val SnapshotIdRegex =
    """(?i)(?:snapshot[_]?id|committedSnapshotId)["']?\s*[:=]\s*"?(\d+)"?""".r

  /**
   * Build the listener and register it on the session. Returns it so the caller
   * can `spark.streams.removeListener(...)` on shutdown if desired.
   */
  def attach(spark: SparkSession, audit: AuditLogger, serviceName: String): StreamingAuditListener = {
    val l = new StreamingAuditListener(audit, serviceName)
    spark.streams.addListener(l)
    logger.info(s"StreamingAuditListener attached (service=$serviceName) -> audit.batch_history")
    l
  }
}
