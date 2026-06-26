package com.hilabs.lakehouse.control.service

import com.hilabs.audit.AuditDatabase
import jakarta.inject.{Inject, Singleton}
import org.slf4j.LoggerFactory
import play.api.inject.ApplicationLifecycle
import slick.jdbc.GetResult
import slick.jdbc.PostgresProfile.api.*

import java.sql.Timestamp
import java.time.{Instant, OffsetDateTime}
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.util.Try

/**
 * Reads the five non-`audit_event` feed sources straight from the `audit_log`
 * Postgres DB (`batch_history`, `dlq_events`, `schema_evolution`,
 * `job_lifecycle`, `replay_log`). The shared [[com.hilabs.audit.AuditService]]
 * has no read helper for these, so — exactly like the Java `EventsService`
 * reusing the audit JdbcTemplate — we open a small Slick pool here via
 * [[AuditDatabase.fromEnv]] (same env-first config as the audit sink).
 *
 * When `AUDIT_JDBC_URL` is unset the pool is `None` and every source returns an
 * empty list, so the events feed never fails because audit is disabled. Row
 * shaping into [[EventDto]] is done by [[EventsService]]; this layer just runs
 * the SQL and hands back primitive tuples.
 */
@Singleton
class AuditFeedRepository @Inject() (lifecycle: ApplicationLifecycle):
  private val log = LoggerFactory.getLogger(classOf[AuditFeedRepository])
  private val ReadTimeout = 15.seconds
  private val PerSourceLimit = 500

  /** None ⇒ audit disabled / unconfigured (the non-event sources contribute nothing). */
  private val db: Option[Database] = AuditDatabase.fromEnv()

  if db.isEmpty then
    log.info("AuditFeedRepository: no audit datasource — events feed uses AuditService.recentEvents only.")

  lifecycle.addStopHook { () =>
    db.foreach(d => Try(d.close()))
    Future.successful(())
  }

  val enabled: Boolean = db.isDefined

  // Column tuple aliases keep the EventsService mapping readable.
  type BatchRow  = (String, String, String, Option[Timestamp], Option[Long], Option[Long], Option[String], Option[String], Option[String])
  type DlqRow    = (Long, Option[String], Option[String], Option[String], Option[String], Option[String], Option[Timestamp])
  type SchemaRow = (Long, Option[String], Option[String], Option[String], Option[String], Option[String], Option[String], Option[Timestamp])
  type JobRow    = (Long, Option[String], Option[String], Option[String], Option[String], Option[String], Option[Timestamp])
  type ReplayRow = (Long, Option[String], Option[String], Option[String], Option[String], Option[Timestamp])

  // Explicit GetResult mappers (passed by name — the tuple aliases erase to the
  // same shapes, so implicit resolution would be ambiguous).
  private val batchGet: GetResult[BatchRow] = GetResult(r =>
    (r.nextString(), r.nextString(), r.nextString(), r.nextTimestampOption(),
     r.nextLongOption(), r.nextLongOption(), r.nextStringOption(), r.nextStringOption(), r.nextStringOption()))
  private val dlqGet: GetResult[DlqRow] = GetResult(r =>
    (r.nextLong(), r.nextStringOption(), r.nextStringOption(), r.nextStringOption(),
     r.nextStringOption(), r.nextStringOption(), r.nextTimestampOption()))
  private val schemaGet: GetResult[SchemaRow] = GetResult(r =>
    (r.nextLong(), r.nextStringOption(), r.nextStringOption(), r.nextStringOption(),
     r.nextStringOption(), r.nextStringOption(), r.nextStringOption(), r.nextTimestampOption()))
  private val jobGet: GetResult[JobRow] = GetResult(r =>
    (r.nextLong(), r.nextStringOption(), r.nextStringOption(), r.nextStringOption(),
     r.nextStringOption(), r.nextStringOption(), r.nextTimestampOption()))
  private val replayGet: GetResult[ReplayRow] = GetResult(r =>
    (r.nextLong(), r.nextStringOption(), r.nextStringOption(), r.nextStringOption(),
     r.nextStringOption(), r.nextTimestampOption()))

  private def ts(from: OffsetDateTime): Timestamp = Timestamp.from(from.toInstant)

  def batchCompletions(from: OffsetDateTime): Seq[BatchRow] =
    read("batch_history") {
      sql"""SELECT service_name, query_name, batch_id, ended_at, rows_in, rows_out,
                   committed_snapshot_id, status, error
            FROM audit.batch_history
            WHERE status IN ('COMPLETED','OK','FAILED') AND ended_at >= ${ts(from)}
            ORDER BY ended_at DESC LIMIT #$PerSourceLimit""".as[BatchRow](batchGet)
    }

  def dlq(from: OffsetDateTime): Seq[DlqRow] =
    read("dlq_events") {
      sql"""SELECT id, service_name, source_bronze_table, resource_type, natural_key,
                   validation_errors, event_ts
            FROM audit.dlq_events WHERE event_ts >= ${ts(from)}
            ORDER BY event_ts DESC LIMIT #$PerSourceLimit""".as[DlqRow](dlqGet)
    }

  def schemaEvolution(from: OffsetDateTime): Seq[SchemaRow] =
    read("schema_evolution") {
      sql"""SELECT id, table_name, change_type, column_name, old_type, new_type,
                   detected_by, event_ts
            FROM audit.schema_evolution WHERE event_ts >= ${ts(from)}
            ORDER BY event_ts DESC LIMIT #$PerSourceLimit""".as[SchemaRow](schemaGet)
    }

  def jobLifecycle(from: OffsetDateTime): Seq[JobRow] =
    read("job_lifecycle") {
      sql"""SELECT id, job_id, action, actor, outcome, detail, event_ts
            FROM audit.job_lifecycle WHERE event_ts >= ${ts(from)}
            ORDER BY event_ts DESC LIMIT #$PerSourceLimit""".as[JobRow](jobGet)
    }

  def replayLog(from: OffsetDateTime): Seq[ReplayRow] =
    read("replay_log") {
      sql"""SELECT id, dataset_id, ingest_mode, actor, outcome, event_ts
            FROM audit.replay_log WHERE event_ts >= ${ts(from)}
            ORDER BY event_ts DESC LIMIT #$PerSourceLimit""".as[ReplayRow](replayGet)
    }

  private def read[A](source: String)(action: DBIO[Seq[A]]): Seq[A] =
    db match
      case None => Seq.empty
      case Some(database) =>
        try Await.result(database.run(action), ReadTimeout)
        catch case e: Exception =>
          log.warn("events: {} read failed: {}", source, e.toString); Seq.empty

object AuditFeedRepository:
  def instant(ts: Option[Timestamp]): Option[Instant] = ts.map(_.toInstant)
