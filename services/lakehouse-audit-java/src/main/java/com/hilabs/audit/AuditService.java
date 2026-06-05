package com.hilabs.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.postgresql.util.PGobject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.lang.Nullable;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Single entry point every Java/Spring service uses to read and write the standard
 * Postgres {@code audit} schema (database {@code audit_log}). Writes are fire-and-forget
 * via {@link Async} (the consuming app must have {@code @EnableAsync}; both producer-svc
 * and control-plane-api already do). Reads are synchronous and used by control-plane-api
 * to back the batches / errors / events endpoints.
 *
 * <p>The bean is wired by {@link AuditAutoConfiguration}, which only activates when the
 * consumer exposes a {@code JdbcTemplate} qualified {@code auditJdbcTemplate} (driven by
 * {@code AUDIT_JDBC_URL}). If no audit datasource is present the auto-config still creates
 * an instance with a {@code null} template so that callers never NPE — every write becomes
 * a logged no-op and every read returns an empty list. This keeps audit strictly best-effort
 * and never on the critical path of ingestion or job control.
 *
 * <p>Tables (authoritative shapes documented on the POJOs):
 * audit_event, batch_history, job_lifecycle, replay_log, schema_evolution,
 * merge_metrics, dlq_events.
 */
@Component
public class AuditService {

    private static final Logger log = LoggerFactory.getLogger(AuditService.class);

    /** Nullable on purpose — absent audit datasource degrades to no-op (see class doc). */
    @Nullable
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;

    public AuditService(@Nullable JdbcTemplate auditJdbcTemplate, ObjectMapper auditObjectMapper) {
        this.jdbc = auditJdbcTemplate;
        this.objectMapper = auditObjectMapper;
        if (auditJdbcTemplate == null) {
            log.warn("AuditService initialised WITHOUT an audit datasource — all audit writes are no-ops. "
                    + "Set AUDIT_JDBC_URL and declare an 'auditDataSource' bean to enable persistence.");
        } else {
            log.info("AuditService initialised against the standard audit schema.");
        }
    }

    public boolean isEnabled() {
        return jdbc != null;
    }

    // =====================================================================
    //  WRITE side — async, best-effort. Never throws to the caller.
    // =====================================================================

    /** Insert one {@code audit.audit_event} row. */
    @Async
    public void logEvent(String serviceName,
                         String eventType,
                         String severity,
                         @Nullable String datasetId,
                         @Nullable String tableName,
                         @Nullable Map<String, Object> payload) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.update(
                    "INSERT INTO audit.audit_event "
                            + "(event_id, event_ts, service_name, event_type, severity, dataset_id, table_name, payload) "
                            + "VALUES (?, now(), ?, ?, ?, ?, ?, ?)",
                    UUID.randomUUID(),
                    serviceName,
                    eventType,
                    severity == null || severity.isBlank() ? "INFO" : severity,
                    datasetId,
                    tableName,
                    jsonb(payload));
        } catch (Exception e) {
            log.warn("audit_event insert failed (service={} type={}): {}", serviceName, eventType, e.toString());
        }
    }

    /**
     * Upsert one {@code audit.batch_history} row keyed by
     * {@code (service_name, query_name, batch_id)}. A failed batch also drops an
     * {@code audit_event} of type {@code BATCH_FAILED}/severity {@code ERROR} so the
     * errors feed picks it up without a second call.
     */
    @Async
    public void logBatch(String serviceName,
                         String queryName,
                         String batchId,
                         @Nullable OffsetDateTime startedAt,
                         @Nullable OffsetDateTime endedAt,
                         @Nullable Long rowsIn,
                         @Nullable Long rowsOut,
                         String status,
                         @Nullable String error,
                         @Nullable String sourceSnapshotId,
                         @Nullable String committedSnapshotId) {
        if (jdbc == null) {
            return;
        }
        Long durationMs = (startedAt != null && endedAt != null)
                ? java.time.Duration.between(startedAt, endedAt).toMillis()
                : null;
        try {
            jdbc.update(
                    "INSERT INTO audit.batch_history "
                            + "(service_name, query_name, batch_id, started_at, ended_at, duration_ms, "
                            + " rows_in, rows_out, status, error, source_snapshot_id, committed_snapshot_id) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            + "ON CONFLICT (service_name, query_name, batch_id) DO UPDATE SET "
                            + "  started_at = COALESCE(EXCLUDED.started_at, batch_history.started_at), "
                            + "  ended_at = COALESCE(EXCLUDED.ended_at, batch_history.ended_at), "
                            + "  duration_ms = COALESCE(EXCLUDED.duration_ms, batch_history.duration_ms), "
                            + "  rows_in = COALESCE(EXCLUDED.rows_in, batch_history.rows_in), "
                            + "  rows_out = COALESCE(EXCLUDED.rows_out, batch_history.rows_out), "
                            + "  status = EXCLUDED.status, "
                            + "  error = EXCLUDED.error, "
                            + "  source_snapshot_id = COALESCE(EXCLUDED.source_snapshot_id, batch_history.source_snapshot_id), "
                            + "  committed_snapshot_id = COALESCE(EXCLUDED.committed_snapshot_id, batch_history.committed_snapshot_id)",
                    serviceName, queryName, batchId,
                    ts(startedAt), ts(endedAt), durationMs,
                    rowsIn, rowsOut, status, error,
                    sourceSnapshotId, committedSnapshotId);
        } catch (Exception e) {
            log.warn("batch_history upsert failed (service={} query={} batch={}): {}",
                    serviceName, queryName, batchId, e.toString());
        }

        if (isFailure(status) || (error != null && !error.isBlank())) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("queryName", queryName);
            payload.put("batchId", batchId);
            payload.put("status", status);
            payload.put("rowsIn", rowsIn);
            payload.put("rowsOut", rowsOut);
            if (error != null) {
                payload.put("error", error);
            }
            logEvent(serviceName, "BATCH_FAILED", "ERROR", null, queryName, payload);
        }
    }

    /** Insert one {@code audit.job_lifecycle} row. */
    @Async
    public void logJobLifecycle(String jobId,
                               String action,
                               @Nullable String actor,
                               @Nullable String outcome,
                               @Nullable String detail) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.update(
                    "INSERT INTO audit.job_lifecycle (job_id, action, actor, outcome, detail) "
                            + "VALUES (?, ?, ?, ?, ?)",
                    jobId, action, actor, outcome, detail);
        } catch (Exception e) {
            log.warn("job_lifecycle insert failed (job={} action={}): {}", jobId, action, e.toString());
        }
    }

    /** Insert one {@code audit.replay_log} row. */
    @Async
    public void logReplay(@Nullable String datasetId,
                         @Nullable String s3Path,
                         @Nullable String ingestMode,
                         @Nullable UUID eventId,
                         @Nullable String actor,
                         @Nullable String outcome) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.update(
                    "INSERT INTO audit.replay_log (dataset_id, s3_path, ingest_mode, event_id, actor, outcome) "
                            + "VALUES (?, ?, ?, ?, ?, ?)",
                    datasetId, s3Path, ingestMode, eventId, actor, outcome);
        } catch (Exception e) {
            log.warn("replay_log insert failed (dataset={} mode={}): {}", datasetId, ingestMode, e.toString());
        }
    }

    /** Insert one {@code audit.merge_metrics} row. */
    @Async
    public void logMerge(String serviceName,
                        String targetTable,
                        @Nullable String batchId,
                        @Nullable Long rowsInserted,
                        @Nullable Long rowsUpdated,
                        @Nullable Long rowsDeleted) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.update(
                    "INSERT INTO audit.merge_metrics "
                            + "(service_name, target_table, batch_id, rows_inserted, rows_updated, rows_deleted) "
                            + "VALUES (?, ?, ?, ?, ?, ?)",
                    serviceName, targetTable, batchId, rowsInserted, rowsUpdated, rowsDeleted);
        } catch (Exception e) {
            log.warn("merge_metrics insert failed (service={} target={}): {}",
                    serviceName, targetTable, e.toString());
        }
    }

    /** Insert one {@code audit.schema_evolution} row. */
    @Async
    public void logSchemaEvolution(String tableName,
                                  String changeType,
                                  @Nullable String columnName,
                                  @Nullable String oldType,
                                  @Nullable String newType,
                                  @Nullable Map<String, Object> detail,
                                  @Nullable String detectedBy) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.update(
                    "INSERT INTO audit.schema_evolution "
                            + "(table_name, change_type, column_name, old_type, new_type, detail, detected_by) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    tableName, changeType, columnName, oldType, newType, jsonb(detail), detectedBy);
        } catch (Exception e) {
            log.warn("schema_evolution insert failed (table={} change={}): {}",
                    tableName, changeType, e.toString());
        }
    }

    /** Insert one {@code audit.dlq_events} row. */
    @Async
    public void logDlq(String serviceName,
                      @Nullable String sourceBronzeTable,
                      @Nullable String resourceType,
                      @Nullable String naturalKey,
                      @Nullable List<String> validationErrors,
                      @Nullable String rawPayload) {
        if (jdbc == null) {
            return;
        }
        try {
            jdbc.update(
                    "INSERT INTO audit.dlq_events "
                            + "(service_name, source_bronze_table, resource_type, natural_key, validation_errors, raw_payload) "
                            + "VALUES (?, ?, ?, ?, ?, ?)",
                    serviceName, sourceBronzeTable, resourceType, naturalKey,
                    jsonb(validationErrors), rawPayload);
        } catch (Exception e) {
            log.warn("dlq_events insert failed (service={} resource={}): {}",
                    serviceName, resourceType, e.toString());
        }
    }

    // =====================================================================
    //  READ side — synchronous. Used by control-plane-api endpoints.
    // =====================================================================

    /**
     * Most recent {@code audit.batch_history} rows for a given service+query,
     * newest first (by {@code ended_at}). Passing a null query returns the latest
     * across all queries of that service.
     */
    public List<BatchRecord> recentBatches(String serviceName, @Nullable String queryName, int limit) {
        if (jdbc == null) {
            return List.of();
        }
        int capped = Math.max(1, Math.min(limit, 1000));
        try {
            if (queryName == null || queryName.isBlank()) {
                return jdbc.query(
                        "SELECT * FROM audit.batch_history WHERE service_name = ? "
                                + "ORDER BY ended_at DESC NULLS LAST LIMIT ?",
                        BATCH_MAPPER, serviceName, capped);
            }
            return jdbc.query(
                    "SELECT * FROM audit.batch_history WHERE service_name = ? AND query_name = ? "
                            + "ORDER BY ended_at DESC NULLS LAST LIMIT ?",
                    BATCH_MAPPER, serviceName, queryName, capped);
        } catch (Exception e) {
            log.warn("recentBatches query failed (service={} query={}): {}", serviceName, queryName, e.toString());
            return List.of();
        }
    }

    /**
     * Recent error-level activity since {@code since} (or the last hour if null),
     * newest first. Reads {@code audit.audit_event} rows whose severity is
     * {@code ERROR} or {@code FATAL}.
     */
    public List<ErrorRow> recentErrors(@Nullable OffsetDateTime since) {
        if (jdbc == null) {
            return List.of();
        }
        OffsetDateTime from = since != null ? since : OffsetDateTime.now(ZoneOffset.UTC).minusHours(1);
        try {
            return jdbc.query(
                    "SELECT event_ts, service_name, event_type, severity, dataset_id, table_name, payload "
                            + "FROM audit.audit_event "
                            + "WHERE severity IN ('ERROR','FATAL') AND event_ts >= ? "
                            + "ORDER BY event_ts DESC LIMIT 500",
                    ERROR_MAPPER, ts(from));
        } catch (Exception e) {
            log.warn("recentErrors query failed: {}", e.toString());
            return List.of();
        }
    }

    /**
     * Recent {@code audit.audit_event} rows since {@code since}, optionally filtered
     * to a set of {@code event_type}s, newest first.
     */
    public List<AuditEvent> recentEvents(@Nullable OffsetDateTime since, @Nullable List<String> types) {
        if (jdbc == null) {
            return List.of();
        }
        OffsetDateTime from = since != null ? since : OffsetDateTime.now(ZoneOffset.UTC).minusHours(1);
        try {
            if (types == null || types.isEmpty()) {
                return jdbc.query(
                        "SELECT * FROM audit.audit_event WHERE event_ts >= ? ORDER BY event_ts DESC LIMIT 500",
                        EVENT_MAPPER, ts(from));
            }
            String placeholders = String.join(",", Collections.nCopies(types.size(), "?"));
            Object[] args = new Object[types.size() + 1];
            args[0] = ts(from);
            for (int i = 0; i < types.size(); i++) {
                args[i + 1] = types.get(i);
            }
            return jdbc.query(
                    "SELECT * FROM audit.audit_event WHERE event_ts >= ? AND event_type IN (" + placeholders + ") "
                            + "ORDER BY event_ts DESC LIMIT 500",
                    EVENT_MAPPER, args);
        } catch (Exception e) {
            log.warn("recentEvents query failed: {}", e.toString());
            return List.of();
        }
    }

    // =====================================================================
    //  Row mappers
    // =====================================================================

    private final RowMapper<BatchRecord> BATCH_MAPPER = (rs, rowNum) -> BatchRecord.builder()
            .serviceName(rs.getString("service_name"))
            .queryName(rs.getString("query_name"))
            .batchId(rs.getString("batch_id"))
            .startedAt(odt(rs, "started_at"))
            .endedAt(odt(rs, "ended_at"))
            .durationMs(nullableLong(rs, "duration_ms"))
            .rowsIn(nullableLong(rs, "rows_in"))
            .rowsOut(nullableLong(rs, "rows_out"))
            .status(rs.getString("status"))
            .error(rs.getString("error"))
            .sourceSnapshotId(rs.getString("source_snapshot_id"))
            .committedSnapshotId(rs.getString("committed_snapshot_id"))
            .build();

    private final RowMapper<ErrorRow> ERROR_MAPPER = (rs, rowNum) -> ErrorRow.builder()
            .eventTs(odt(rs, "event_ts"))
            .serviceName(rs.getString("service_name"))
            .eventType(rs.getString("event_type"))
            .severity(rs.getString("severity"))
            .datasetId(rs.getString("dataset_id"))
            .tableName(rs.getString("table_name"))
            .payload(readJson(rs.getString("payload")))
            .build();

    private final RowMapper<AuditEvent> EVENT_MAPPER = (rs, rowNum) -> AuditEvent.builder()
            .eventId(rs.getObject("event_id", UUID.class))
            .eventTs(odt(rs, "event_ts"))
            .serviceName(rs.getString("service_name"))
            .eventType(rs.getString("event_type"))
            .severity(rs.getString("severity"))
            .datasetId(rs.getString("dataset_id"))
            .tableName(rs.getString("table_name"))
            .payload(readJson(rs.getString("payload")))
            .createdAt(odt(rs, "created_at"))
            .build();

    // =====================================================================
    //  helpers
    // =====================================================================

    /** Build a Postgres JSONB-typed object from a Java value, or null. */
    @Nullable
    private Object jsonb(@Nullable Object value) {
        if (value == null) {
            return null;
        }
        try {
            PGobject obj = new PGobject();
            obj.setType("jsonb");
            obj.setValue(objectMapper.writeValueAsString(value));
            return obj;
        } catch (JsonProcessingException | SQLException e) {
            log.warn("Failed to serialize audit JSONB payload: {}", e.toString());
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    @Nullable
    private Map<String, Object> readJson(@Nullable String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            return objectMapper.readValue(json, Map.class);
        } catch (Exception e) {
            // Keep the raw string visible rather than dropping it on a parse error.
            Map<String, Object> fallback = new LinkedHashMap<>();
            fallback.put("_raw", json);
            return fallback;
        }
    }

    @Nullable
    private static Timestamp ts(@Nullable OffsetDateTime odt) {
        return odt == null ? null : Timestamp.from(odt.toInstant());
    }

    @Nullable
    private static OffsetDateTime odt(ResultSet rs, String col) throws SQLException {
        // Prefer the JDBC 4.2 path; fall back to Timestamp for H2 / older drivers.
        try {
            OffsetDateTime v = rs.getObject(col, OffsetDateTime.class);
            if (v != null || rs.wasNull()) {
                return v;
            }
        } catch (SQLException ignored) {
            // driver doesn't support OffsetDateTime extraction — fall through
        }
        Timestamp t = rs.getTimestamp(col);
        return t == null ? null : t.toInstant().atOffset(ZoneOffset.UTC);
    }

    @Nullable
    private static Long nullableLong(ResultSet rs, String col) throws SQLException {
        long v = rs.getLong(col);
        return rs.wasNull() ? null : v;
    }

    private static boolean isFailure(@Nullable String status) {
        return status != null
                && (status.equalsIgnoreCase("FAILED")
                || status.equalsIgnoreCase("ERROR")
                || status.equalsIgnoreCase("FATAL"));
    }
}
