package com.hilabs.audit

import java.time.OffsetDateTime
import java.util.UUID
import scala.concurrent.Future

/**
 * The single contract every backend service uses to read and write the standard Postgres
 * `audit` schema (database `audit_log`).
 *
 * Writes are fire-and-forget (return Unit): they run asynchronously and never throw to the
 * caller, so audit is never on the critical path of ingestion or job control. Reads return a
 * `Future` and are used by control-plane-api to back the batches / errors / events endpoints.
 *
 * The default implementation is [[AuditServiceImpl]]; when no audit datasource is configured an
 * instance is still created with no database so writes are no-ops and reads return empty.
 *
 * Tables (authoritative shapes documented on the model case classes):
 * audit_event, batch_history, job_lifecycle, replay_log, schema_evolution, merge_metrics, dlq_events.
 */
trait AuditService:

  /** True when an audit datasource is wired; false means every call is a no-op. */
  def enabled: Boolean

  // ---- writes (fire-and-forget, best-effort) --------------------------------

  /** Insert one `audit.audit_event` row. `payload` is raw JSON text. */
  def logEvent(
      serviceName: String,
      eventType: String,
      severity: String,
      datasetId: Option[String] = None,
      tableName: Option[String] = None,
      payload: Option[String] = None
  ): Unit

  /**
   * Upsert one `audit.batch_history` row keyed by `(service_name, query_name, batch_id)`.
   * A failed batch also drops a `BATCH_FAILED`/`ERROR` `audit_event` so the errors feed
   * picks it up without a second call.
   */
  def logBatch(
      serviceName: String,
      queryName: String,
      batchId: String,
      startedAt: Option[OffsetDateTime],
      endedAt: Option[OffsetDateTime],
      rowsIn: Option[Long],
      rowsOut: Option[Long],
      status: String,
      error: Option[String] = None,
      sourceSnapshotId: Option[String] = None,
      committedSnapshotId: Option[String] = None
  ): Unit

  /** Insert one `audit.job_lifecycle` row. */
  def logJobLifecycle(
      jobId: String,
      action: String,
      actor: Option[String] = None,
      outcome: Option[String] = None,
      detail: Option[String] = None
  ): Unit

  /** Insert one `audit.replay_log` row. */
  def logReplay(
      datasetId: Option[String],
      s3Path: Option[String],
      ingestMode: Option[String],
      eventId: Option[UUID],
      actor: Option[String],
      outcome: Option[String]
  ): Unit

  /** Insert one `audit.merge_metrics` row. */
  def logMerge(
      serviceName: String,
      targetTable: String,
      batchId: Option[String],
      rowsInserted: Option[Long],
      rowsUpdated: Option[Long],
      rowsDeleted: Option[Long]
  ): Unit

  /** Insert one `audit.schema_evolution` row. `detail` is raw JSON text. */
  def logSchemaEvolution(
      tableName: String,
      changeType: String,
      columnName: Option[String],
      oldType: Option[String],
      newType: Option[String],
      detail: Option[String],
      detectedBy: Option[String]
  ): Unit

  /** Insert one `audit.dlq_events` row. `validationErrors` is stored as a JSON array. */
  def logDlq(
      serviceName: String,
      sourceBronzeTable: Option[String],
      resourceType: Option[String],
      naturalKey: Option[String],
      validationErrors: Seq[String],
      rawPayload: Option[String]
  ): Unit

  // ---- reads ----------------------------------------------------------------

  /** Most recent `audit.batch_history` rows for a service (+ optional query), newest first. */
  def recentBatches(serviceName: String, queryName: Option[String], limit: Int): Future[Seq[BatchRecord]]

  /** Recent ERROR/FATAL events since `since` (default: last hour), newest first. */
  def recentErrors(since: Option[OffsetDateTime]): Future[Seq[ErrorRow]]

  /** Recent `audit.audit_event` rows since `since`, optionally filtered to a set of event types. */
  def recentEvents(since: Option[OffsetDateTime], types: Seq[String]): Future[Seq[AuditEvent]]
