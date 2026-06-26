package com.hilabs.audit

import java.time.OffsetDateTime
import java.util.UUID

/**
 * Row of `audit.audit_event` — the generic "something happened" event.
 *
 * `payload` is the raw JSONB text (callers serialize/parse with their own JSON
 * library; the audit library stays framework-agnostic). `eventId` / `eventTs` /
 * `createdAt` are filled in by the writer or the DB default when absent.
 *
 * {{{
 * audit.audit_event(
 *   event_id UUID PRIMARY KEY,
 *   event_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
 *   service_name TEXT NOT NULL,
 *   event_type TEXT NOT NULL,
 *   severity TEXT NOT NULL DEFAULT 'INFO',
 *   dataset_id TEXT,
 *   table_name TEXT,
 *   payload JSONB,
 *   created_at TIMESTAMPTZ NOT NULL DEFAULT now())
 * }}}
 */
final case class AuditEvent(
    eventId: Option[UUID],
    eventTs: Option[OffsetDateTime],
    serviceName: String,
    eventType: String,
    severity: String,
    datasetId: Option[String],
    tableName: Option[String],
    payload: Option[String],
    createdAt: Option[OffsetDateTime]
)

/**
 * Row of `audit.batch_history` — one micro-batch / job run.
 * Composite PK `(service_name, query_name, batch_id)`; writes upsert on that key.
 */
final case class BatchRecord(
    serviceName: String,
    queryName: String,
    batchId: String,
    startedAt: Option[OffsetDateTime],
    endedAt: Option[OffsetDateTime],
    durationMs: Option[Long],
    rowsIn: Option[Long],
    rowsOut: Option[Long],
    status: String,
    error: Option[String],
    sourceSnapshotId: Option[String],
    committedSnapshotId: Option[String]
)

/**
 * Read-side projection returned by [[AuditService.recentErrors]] — a flattened view of an
 * `audit.audit_event` row whose severity is ERROR/FATAL (plus failed `batch_history` rows,
 * surfaced via `event_type = BATCH_FAILED`).
 */
final case class ErrorRow(
    eventTs: Option[OffsetDateTime],
    serviceName: String,
    eventType: String,
    severity: String,
    datasetId: Option[String],
    tableName: Option[String],
    payload: Option[String]
)

/** Row of `audit.replay_log` — a re-emitted ingest pointer event. */
final case class ReplayRecord(
    datasetId: Option[String],
    s3Path: Option[String],
    ingestMode: Option[String],
    eventId: Option[UUID],
    actor: Option[String],
    outcome: Option[String]
)

/** Row of `audit.job_lifecycle` — an operator/system job action (start/stop/restart/pause). */
final case class JobLifecycleRecord(
    jobId: String,
    action: String,
    actor: Option[String],
    outcome: Option[String],
    detail: Option[String]
)

/** Row of `audit.schema_evolution` — a detected DDL change. */
final case class SchemaEvolutionRecord(
    tableName: String,
    changeType: String,
    columnName: Option[String],
    oldType: Option[String],
    newType: Option[String],
    detail: Option[String],
    detectedBy: Option[String]
)
