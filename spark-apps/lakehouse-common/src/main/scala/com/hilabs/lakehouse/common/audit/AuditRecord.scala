package com.hilabs.lakehouse.common.audit

import java.time.Instant
import java.util.UUID

/**
 * Immutable, already-serialized representations of the rows the Scala
 * [[AuditLogger]] can write to the Postgres `audit` schema.
 *
 * Why a sealed ADT and not just `Map[String, Any]`?
 *   - The producer hot-path (`AuditLogger.log*`) does the *cheap* work of
 *     capturing primitives + JSON-stringifying any free-form payload, then
 *     enqueues an immutable value. The background flusher does the *expensive*
 *     work (JDBC). Keeping the queued element a closed set of `final case
 *     class`es lets [[JdbcAuditSink]] group a drained batch by `getClass` and
 *     run exactly one prepared-statement batch per target table.
 *   - Free-form / nullable columns are pre-rendered: JSONB columns arrive as
 *     `String` (already `::jsonb`-castable), optional text columns as
 *     `Option[String]`. The sink therefore never needs Circe or any reflection
 *     at write time.
 *
 * Each subtype maps 1:1 to one table in the AUDIT block:
 *   - [[AuditRecord.Event]]            -> audit.audit_event
 *   - [[AuditRecord.Batch]]            -> audit.batch_history
 *   - [[AuditRecord.Merge]]            -> audit.merge_metrics
 *   - [[AuditRecord.SchemaEvolution]]  -> audit.schema_evolution
 *   - [[AuditRecord.Dlq]]              -> audit.dlq_events
 *
 * (audit.job_lifecycle and audit.replay_log are written by the Java
 * `lakehouse-audit-java` artifact from the control-plane, not from Spark, so
 * they intentionally have no Scala record here.)
 *
 * [[JdbcAuditSink]] dispatches purely on `getClass`, so the trait stays a bare
 * marker - no abstract members (a `def sinkTable` would otherwise collide with
 * the `Merge.targetTable` field, which names the *merge* target, not the sink).
 */
sealed trait AuditRecord extends Product with Serializable

object AuditRecord {

  // ---------------------------------------------------------------------------
  // audit.audit_event
  // ---------------------------------------------------------------------------
  /**
   * A generic, structured event. `payloadJson` is an already-serialized JSON
   * *object* string (see [[AuditLogger.jsonifyMap]]) bound to the `payload`
   * JSONB column via `?::jsonb`.
   */
  final case class Event(
    eventId:     UUID,
    eventTs:     Instant,
    serviceName: String,
    eventType:   String,
    severity:    String,
    datasetId:   Option[String],
    tableName:   Option[String],
    payloadJson: String
  ) extends AuditRecord

  // ---------------------------------------------------------------------------
  // audit.batch_history
  // ---------------------------------------------------------------------------
  /**
   * One micro-batch / job slice. PK is (service_name, query_name, batch_id);
   * the sink upserts so a replayed batch overwrites rather than collides.
   */
  final case class Batch(
    serviceName:         String,
    queryName:           String,
    batchId:             String,
    startedAt:           Instant,
    endedAt:             Instant,
    durationMs:          Long,
    rowsIn:              Long,
    rowsOut:             Long,
    status:              String,
    error:               Option[String],
    sourceSnapshotId:    Option[String],
    committedSnapshotId: Option[String]
  ) extends AuditRecord

  // ---------------------------------------------------------------------------
  // audit.merge_metrics
  // ---------------------------------------------------------------------------
  /**
   * Insert/update/delete counts emitted by a MoR `MERGE` (silver/gold).
   *
   * NOTE: `targetTable` here is the *merge* target (the silver/gold Iceberg
   * table being merged into) bound to `merge_metrics.target_table`. It is NOT
   * the Postgres sink table - the sink for every [[AuditRecord]] is fixed by
   * its type, dispatched via `getClass`.
   */
  final case class Merge(
    serviceName:  String,
    targetTable:  String,            // -> merge_metrics.target_table (the merge target)
    batchId:      Option[String],
    rowsInserted: Long,
    rowsUpdated:  Long,
    rowsDeleted:  Long,
    eventTs:      Instant
  ) extends AuditRecord

  // ---------------------------------------------------------------------------
  // audit.schema_evolution
  // ---------------------------------------------------------------------------
  /**
   * A detected schema change against a bronze/silver/gold table. `detail` is an
   * optional already-serialized JSONB object string.
   */
  final case class SchemaEvolution(
    tableName:  String,
    changeType: String,
    columnName: Option[String],
    oldType:    Option[String],
    newType:    Option[String],
    detail:     Option[String],
    detectedBy: Option[String],
    eventTs:    Instant
  ) extends AuditRecord

  // ---------------------------------------------------------------------------
  // audit.dlq_events
  // ---------------------------------------------------------------------------
  /**
   * A record that failed FHIR/US-Core validation and was routed to the
   * dead-letter table. `validationErrorsJson` is an already-serialized JSON
   * *array* string (see [[AuditLogger.jsonifyErrors]]).
   */
  final case class Dlq(
    serviceName:          String,
    sourceBronzeTable:    Option[String],
    resourceType:         Option[String],
    naturalKey:           Option[String],
    validationErrorsJson: String,
    rawPayload:           Option[String],
    eventTs:              Instant
  ) extends AuditRecord
}
