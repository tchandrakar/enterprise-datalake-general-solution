package com.hilabs.audit

import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import slick.jdbc.GetResult
import slick.jdbc.PostgresProfile.api.*

import java.time.{OffsetDateTime, ZoneOffset}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/**
 * Slick 3.5 implementation of [[AuditService]] over the `audit_log` Postgres database.
 *
 * `db` is optional: when None (no audit datasource configured) every write is a no-op and every
 * read returns an empty list, so audit is strictly best-effort and never blocks the caller.
 * Plain SQL is used deliberately so the exact statements (ON CONFLICT upsert, `::jsonb` casts,
 * `now()`, `NULLS LAST`) match the previous Java implementation byte-for-byte.
 */
final class AuditServiceImpl(db: Option[Database])(using ec: ExecutionContext) extends AuditService:

  private val log = LoggerFactory.getLogger(classOf[AuditServiceImpl])

  if db.isEmpty then
    log.warn(
      "AuditService initialised WITHOUT an audit datasource — all audit writes are no-ops. " +
        "Set AUDIT_JDBC_URL to enable persistence."
    )
  else log.info("AuditService initialised against the standard audit schema.")

  override def enabled: Boolean = db.isDefined

  // ---- writes ---------------------------------------------------------------

  override def logEvent(
      serviceName: String,
      eventType: String,
      severity: String,
      datasetId: Option[String],
      tableName: Option[String],
      payload: Option[String]
  ): Unit =
    val sev = Option(severity).map(_.trim).filter(_.nonEmpty).getOrElse("INFO")
    fireAndForget(s"audit_event insert (service=$serviceName type=$eventType)") {
      sqlu"""INSERT INTO audit.audit_event
               (event_id, event_ts, service_name, event_type, severity, dataset_id, table_name, payload)
             VALUES (${UUID.randomUUID().toString}::uuid, now(), $serviceName, $eventType, $sev,
                     $datasetId, $tableName, ${payload}::jsonb)"""
    }

  override def logBatch(
      serviceName: String,
      queryName: String,
      batchId: String,
      startedAt: Option[OffsetDateTime],
      endedAt: Option[OffsetDateTime],
      rowsIn: Option[Long],
      rowsOut: Option[Long],
      status: String,
      error: Option[String],
      sourceSnapshotId: Option[String],
      committedSnapshotId: Option[String]
  ): Unit =
    val durationMs: Option[Long] =
      for s <- startedAt; e <- endedAt yield java.time.Duration.between(s, e).toMillis
    val startedTs = startedAt.map(toTs)
    val endedTs   = endedAt.map(toTs)
    fireAndForget(s"batch_history upsert (service=$serviceName query=$queryName batch=$batchId)") {
      sqlu"""INSERT INTO audit.batch_history
               (service_name, query_name, batch_id, started_at, ended_at, duration_ms,
                rows_in, rows_out, status, error, source_snapshot_id, committed_snapshot_id)
             VALUES ($serviceName, $queryName, $batchId, $startedTs, $endedTs, $durationMs,
                     $rowsIn, $rowsOut, $status, $error, $sourceSnapshotId, $committedSnapshotId)
             ON CONFLICT (service_name, query_name, batch_id) DO UPDATE SET
               started_at            = COALESCE(EXCLUDED.started_at, batch_history.started_at),
               ended_at              = COALESCE(EXCLUDED.ended_at, batch_history.ended_at),
               duration_ms           = COALESCE(EXCLUDED.duration_ms, batch_history.duration_ms),
               rows_in               = COALESCE(EXCLUDED.rows_in, batch_history.rows_in),
               rows_out              = COALESCE(EXCLUDED.rows_out, batch_history.rows_out),
               status                = EXCLUDED.status,
               error                 = EXCLUDED.error,
               source_snapshot_id    = COALESCE(EXCLUDED.source_snapshot_id, batch_history.source_snapshot_id),
               committed_snapshot_id = COALESCE(EXCLUDED.committed_snapshot_id, batch_history.committed_snapshot_id)"""
    }
    if isFailure(status) || error.exists(e => e != null && e.trim.nonEmpty) then
      val payload = Json.obj(
        "queryName" -> queryName,
        "batchId"   -> batchId,
        "status"    -> status,
        "rowsIn"    -> rowsIn.map(java.lang.Long.valueOf).orNull,
        "rowsOut"   -> rowsOut.map(java.lang.Long.valueOf).orNull,
        "error"     -> error.orNull
      )
      logEvent(serviceName, "BATCH_FAILED", "ERROR", None, Some(queryName), Some(payload))

  override def logJobLifecycle(
      jobId: String,
      action: String,
      actor: Option[String],
      outcome: Option[String],
      detail: Option[String]
  ): Unit =
    fireAndForget(s"job_lifecycle insert (job=$jobId action=$action)") {
      sqlu"""INSERT INTO audit.job_lifecycle (job_id, action, actor, outcome, detail)
             VALUES ($jobId, $action, $actor, $outcome, $detail)"""
    }

  override def logReplay(
      datasetId: Option[String],
      s3Path: Option[String],
      ingestMode: Option[String],
      eventId: Option[UUID],
      actor: Option[String],
      outcome: Option[String]
  ): Unit =
    val eventIdStr = eventId.map(_.toString)
    fireAndForget(s"replay_log insert (dataset=$datasetId mode=$ingestMode)") {
      sqlu"""INSERT INTO audit.replay_log (dataset_id, s3_path, ingest_mode, event_id, actor, outcome)
             VALUES ($datasetId, $s3Path, $ingestMode, ${eventIdStr}::uuid, $actor, $outcome)"""
    }

  override def logMerge(
      serviceName: String,
      targetTable: String,
      batchId: Option[String],
      rowsInserted: Option[Long],
      rowsUpdated: Option[Long],
      rowsDeleted: Option[Long]
  ): Unit =
    fireAndForget(s"merge_metrics insert (service=$serviceName target=$targetTable)") {
      sqlu"""INSERT INTO audit.merge_metrics
               (service_name, target_table, batch_id, rows_inserted, rows_updated, rows_deleted)
             VALUES ($serviceName, $targetTable, $batchId, $rowsInserted, $rowsUpdated, $rowsDeleted)"""
    }

  override def logSchemaEvolution(
      tableName: String,
      changeType: String,
      columnName: Option[String],
      oldType: Option[String],
      newType: Option[String],
      detail: Option[String],
      detectedBy: Option[String]
  ): Unit =
    fireAndForget(s"schema_evolution insert (table=$tableName change=$changeType)") {
      sqlu"""INSERT INTO audit.schema_evolution
               (table_name, change_type, column_name, old_type, new_type, detail, detected_by)
             VALUES ($tableName, $changeType, $columnName, $oldType, $newType, ${detail}::jsonb, $detectedBy)"""
    }

  override def logDlq(
      serviceName: String,
      sourceBronzeTable: Option[String],
      resourceType: Option[String],
      naturalKey: Option[String],
      validationErrors: Seq[String],
      rawPayload: Option[String]
  ): Unit =
    val errsJson = Json.arr(validationErrors)
    fireAndForget(s"dlq_events insert (service=$serviceName resource=$resourceType)") {
      sqlu"""INSERT INTO audit.dlq_events
               (service_name, source_bronze_table, resource_type, natural_key, validation_errors, raw_payload)
             VALUES ($serviceName, $sourceBronzeTable, $resourceType, $naturalKey, ${errsJson}::jsonb, $rawPayload)"""
    }

  // ---- reads ----------------------------------------------------------------

  override def recentBatches(serviceName: String, queryName: Option[String], limit: Int): Future[Seq[BatchRecord]] =
    val capped = math.max(1, math.min(limit, 1000))
    runRead(Seq.empty[BatchRecord]) {
      queryName.filter(_.trim.nonEmpty) match
        case Some(q) =>
          sql"""SELECT service_name, query_name, batch_id, started_at, ended_at, duration_ms,
                       rows_in, rows_out, status, error, source_snapshot_id, committed_snapshot_id
                FROM audit.batch_history
                WHERE service_name = $serviceName AND query_name = $q
                ORDER BY ended_at DESC NULLS LAST LIMIT $capped""".as[BatchRecord]
        case None =>
          sql"""SELECT service_name, query_name, batch_id, started_at, ended_at, duration_ms,
                       rows_in, rows_out, status, error, source_snapshot_id, committed_snapshot_id
                FROM audit.batch_history
                WHERE service_name = $serviceName
                ORDER BY ended_at DESC NULLS LAST LIMIT $capped""".as[BatchRecord]
    }

  override def recentErrors(since: Option[OffsetDateTime]): Future[Seq[ErrorRow]] =
    val from = toTs(since.getOrElse(OffsetDateTime.now(ZoneOffset.UTC).minusHours(1)))
    runRead(Seq.empty[ErrorRow]) {
      sql"""SELECT event_ts, service_name, event_type, severity, dataset_id, table_name, payload
            FROM audit.audit_event
            WHERE severity IN ('ERROR','FATAL') AND event_ts >= $from
            ORDER BY event_ts DESC LIMIT 500""".as[ErrorRow]
    }

  override def recentEvents(since: Option[OffsetDateTime], types: Seq[String]): Future[Seq[AuditEvent]] =
    val from = toTs(since.getOrElse(OffsetDateTime.now(ZoneOffset.UTC).minusHours(1)))
    // event_type tokens are sanitized to [A-Za-z0-9_] before splicing, so the IN-list is injection-safe.
    val cleaned = types.map(_.replaceAll("[^A-Za-z0-9_]", "")).filter(_.nonEmpty)
    runRead(Seq.empty[AuditEvent]) {
      if cleaned.isEmpty then
        sql"""SELECT event_id, event_ts, service_name, event_type, severity, dataset_id, table_name, payload, created_at
              FROM audit.audit_event
              WHERE event_ts >= $from
              ORDER BY event_ts DESC LIMIT 500""".as[AuditEvent]
      else
        val inList = cleaned.map(t => s"'$t'").mkString(",")
        sql"""SELECT event_id, event_ts, service_name, event_type, severity, dataset_id, table_name, payload, created_at
              FROM audit.audit_event
              WHERE event_ts >= $from AND event_type IN (#$inList)
              ORDER BY event_ts DESC LIMIT 500""".as[AuditEvent]
    }

  // ---- internals ------------------------------------------------------------

  private def fireAndForget(label: String)(action: DBIO[?]): Unit =
    db.foreach { database =>
      database.run(action).failed.foreach(e => log.warn("{} failed: {}", label, e.toString))
    }

  private def runRead[A](empty: => Seq[A])(action: DBIO[Seq[A]]): Future[Seq[A]] =
    db match
      case None => Future.successful(empty)
      case Some(database) =>
        database.run(action).recover { case e =>
          log.warn("audit read failed: {}", e.toString)
          empty
        }

  private def toTs(o: OffsetDateTime): java.sql.Timestamp = java.sql.Timestamp.from(o.toInstant)
  private def toOdt(ts: java.sql.Timestamp): OffsetDateTime = ts.toInstant.atOffset(ZoneOffset.UTC)

  private def isFailure(status: String): Boolean =
    status != null && Set("failed", "error", "fatal").contains(status.toLowerCase)

  // Positional GetResult mappers (column order matches each SELECT above).
  private given GetResult[BatchRecord] = GetResult: r =>
    BatchRecord(
      serviceName = r.nextString(),
      queryName = r.nextString(),
      batchId = r.nextString(),
      startedAt = r.nextTimestampOption().map(toOdt),
      endedAt = r.nextTimestampOption().map(toOdt),
      durationMs = r.nextLongOption(),
      rowsIn = r.nextLongOption(),
      rowsOut = r.nextLongOption(),
      status = r.nextString(),
      error = r.nextStringOption(),
      sourceSnapshotId = r.nextStringOption(),
      committedSnapshotId = r.nextStringOption()
    )

  private given GetResult[ErrorRow] = GetResult: r =>
    ErrorRow(
      eventTs = r.nextTimestampOption().map(toOdt),
      serviceName = r.nextString(),
      eventType = r.nextString(),
      severity = r.nextString(),
      datasetId = r.nextStringOption(),
      tableName = r.nextStringOption(),
      payload = r.nextStringOption()
    )

  private given GetResult[AuditEvent] = GetResult: r =>
    AuditEvent(
      eventId = r.nextStringOption().map(UUID.fromString),
      eventTs = r.nextTimestampOption().map(toOdt),
      serviceName = r.nextString(),
      eventType = r.nextString(),
      severity = r.nextString(),
      datasetId = r.nextStringOption(),
      tableName = r.nextStringOption(),
      payload = r.nextStringOption(),
      createdAt = r.nextTimestampOption().map(toOdt)
    )

/** Minimal JSON helper for the few audit payloads the library serializes itself. */
private object Json:
  private val mapper = new ObjectMapper()

  /** Serialize an ordered set of (key, java-value) pairs to a JSON object string. */
  def obj(pairs: (String, Any)*): String =
    val m = new java.util.LinkedHashMap[String, Any]()
    pairs.foreach { case (k, v) => m.put(k, v) }
    mapper.writeValueAsString(m)

  /** Serialize a sequence of strings to a JSON array string. */
  def arr(items: Seq[String]): String =
    import scala.jdk.CollectionConverters.*
    mapper.writeValueAsString(items.asJava)
