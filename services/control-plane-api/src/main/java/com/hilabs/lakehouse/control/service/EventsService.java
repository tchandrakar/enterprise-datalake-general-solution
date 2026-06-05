package com.hilabs.lakehouse.control.service;

import com.hilabs.audit.AuditEvent;
import com.hilabs.audit.AuditService;
import com.hilabs.lakehouse.control.model.EventDto;
import com.hilabs.lakehouse.control.model.EventSummaryDto;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Service;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Builds the unified, newest-first activity feed behind {@code GET /api/v1/events}.
 *
 * <p>It coalesces five audit sources into one {@link EventDto} stream:
 * <ol>
 *   <li>{@code audit.audit_event} — read through {@link AuditService#recentEvents}
 *       (the canonical read helper); mapped to logical UI types by event_type/severity.</li>
 *   <li>{@code audit.batch_history} where {@code status = 'COMPLETED'} — batch commits,
 *       typed by medallion layer (bronze/silver/gold) inferred from the service/query/table.</li>
 *   <li>{@code audit.dlq_events} — dead-letter / validation rejects.</li>
 *   <li>{@code audit.schema_evolution} — detected DDL drift.</li>
 *   <li>{@code audit.job_lifecycle} — operator start/stop/restart actions.</li>
 * </ol>
 *
 * <p>The four non-audit_event sources have no dedicated {@link AuditService} read helper,
 * so we read them with the same {@code auditJdbcTemplate} the audit library publishes
 * (qualified {@code auditJdbcTemplate}). That template is {@code null} when {@code AUDIT_JDBC_URL}
 * is unset — exactly the degraded mode {@link AuditService} itself tolerates — in which case
 * those sources simply contribute nothing and the feed falls back to whatever
 * {@code recentEvents} returns (also empty). The endpoint therefore never fails just because
 * audit is disabled.
 *
 * <p>This service is read-only and never writes; it does not duplicate the
 * progress/job-action audit rows the control plane already persists elsewhere.
 */
@Slf4j
@Service
public class EventsService {

    private static final int PER_SOURCE_LIMIT = 500;

    private final AuditService audit;

    /** Nullable on purpose — absent audit datasource ⇒ the non-event sources contribute nothing. */
    @Nullable
    private final JdbcTemplate jdbc;

    public EventsService(AuditService audit,
                         @Qualifier("auditJdbcTemplate") @Nullable JdbcTemplate auditJdbcTemplate) {
        this.audit = audit;
        this.jdbc = auditJdbcTemplate;
    }

    /**
     * Recent events since {@code since} (defaults to the last hour when null), optionally
     * filtered to a set of logical UI {@code types}, newest first.
     *
     * @param since ISO instant lower bound (inclusive); null ⇒ last hour
     * @param types logical UI types to keep (e.g. {@code gold_commit}, {@code error});
     *              null/empty ⇒ all types
     * @param limit max rows to return after merge+sort
     */
    public List<EventDto> recentEvents(@Nullable Instant since, @Nullable List<String> types, int limit) {
        OffsetDateTime from = (since == null ? OffsetDateTime.now(ZoneOffset.UTC).minusHours(1)
                : since.atOffset(ZoneOffset.UTC));
        Set<String> typeFilter = (types == null || types.isEmpty()) ? null : new LinkedHashSet<>(types);

        List<EventDto> merged = new ArrayList<>();
        merged.addAll(fromAuditEvents(from));
        merged.addAll(fromBatchCompletions(from));
        merged.addAll(fromDlq(from));
        merged.addAll(fromSchemaEvolution(from));
        merged.addAll(fromJobLifecycle(from));
        merged.addAll(fromReplayLog(from));

        List<EventDto> out = new ArrayList<>(merged.size());
        for (EventDto e : merged) {
            if (typeFilter != null && !typeFilter.contains(e.type())) {
                continue;
            }
            out.add(e);
        }
        out.sort(Comparator.comparing(
                EventDto::ts, Comparator.nullsLast(Comparator.reverseOrder())));
        int capped = Math.max(1, Math.min(limit, PER_SOURCE_LIMIT * 2));
        if (out.size() > capped) {
            return out.subList(0, capped);
        }
        return out;
    }

    /**
     * Thin roll-up of {@link #recentEvents} for the bell badge: the same window/type
     * filter, but reduced to per-category counts and the newest timestamp.
     *
     * <p>The returned {@code counts} map always carries all four notification buckets
     * ({@code error, success, warning, info}), defaulting to {@code 0}. {@code latestTs}
     * is the newest event's timestamp, or {@code null} when the window is empty.
     *
     * @param since ISO instant lower bound (inclusive); null ⇒ last hour
     * @param types logical UI types to keep; null/empty ⇒ all types
     */
    public EventSummaryDto summarize(@Nullable Instant since, @Nullable List<String> types) {
        List<EventDto> events = recentEvents(since, types, PER_SOURCE_LIMIT * 2);

        Map<String, Long> counts = new LinkedHashMap<>();
        counts.put("error", 0L);
        counts.put("success", 0L);
        counts.put("warning", 0L);
        counts.put("info", 0L);
        for (EventDto e : events) {
            String category = (e.category() == null || e.category().isBlank()) ? "info" : e.category();
            counts.merge(counts.containsKey(category) ? category : "info", 1L, Long::sum);
        }

        // recentEvents() is sorted newest-first, so the head carries the latest ts.
        Instant latestTs = events.isEmpty() ? null : events.get(0).ts();
        String sinceStr = since == null ? null : since.toString();
        return new EventSummaryDto(sinceStr, events.size(), counts, latestTs);
    }

    // =====================================================================
    //  audit.audit_event  (via the canonical AuditService read helper)
    // =====================================================================

    private List<EventDto> fromAuditEvents(OffsetDateTime from) {
        List<AuditEvent> rows = audit.recentEvents(from, null);
        List<EventDto> out = new ArrayList<>(rows.size());
        for (AuditEvent r : rows) {
            String type = mapEventType(r.getEventType(), r.getSeverity());
            // batch_history completions are surfaced (with rich row counts) by
            // fromBatchCompletions(); skip the thin BATCH_COMMITTED audit_event twin so the
            // feed shows one commit per batch, not two.
            if ("BATCH_COMMITTED".equalsIgnoreCase(r.getEventType())) {
                continue;
            }
            String node = firstNonBlank(r.getServiceName(), r.getTableName(), r.getDatasetId());
            String title = titleForEvent(r, type);
            String detail = detailForEvent(r);
            String severity = severityOrInfo(r.getSeverity());
            String id = "ae:" + (r.getEventId() != null ? r.getEventId() : (node + ":" + instant(r.getEventTs())));
            out.add(new EventDto(
                    id,
                    instant(r.getEventTs()),
                    type,
                    severity,
                    categoryFor(type, severity),
                    node,
                    r.getDatasetId(),
                    r.getTableName(),
                    title,
                    detail,
                    dedupeKeyOr(id)));
        }
        return out;
    }

    /**
     * Maps an {@code audit_event.event_type} (+severity) to a logical UI type. Anything ERROR/FATAL
     * collapses to {@code error}; commit-like events route to the matching medallion layer.
     */
    static String mapEventType(@Nullable String eventType, @Nullable String severity) {
        if (isError(severity)) {
            return "error";
        }
        String t = eventType == null ? "" : eventType.toLowerCase();
        if (t.contains("dlq") || t.contains("dead_letter")) return "dlq";
        if (t.contains("schema")) return "schema_evolution";
        if (t.contains("replay")) return "replay";
        if (t.contains("job") || t.contains("lifecycle")) return "job_lifecycle";
        if (t.contains("maintenance") || t.contains("compaction") || t.contains("expire")
                || t.contains("rewrite") || t.contains("optimize") || t.contains("vacuum")) {
            return "maintenance";
        }
        if (t.contains("gold")) return "gold_commit";
        if (t.contains("silver")) return "silver_commit";
        if (t.contains("bronze")) return "bronze_commit";
        // Fall back to the medallion hint carried on table/dataset, else generic maintenance.
        return "maintenance";
    }

    // =====================================================================
    //  audit.batch_history  (status = COMPLETED|OK commits + FAILED failures)
    // =====================================================================

    private List<EventDto> fromBatchCompletions(OffsetDateTime from) {
        if (jdbc == null) {
            return List.of();
        }
        try {
            // Spec calls for the terminal commit states (COMPLETED, plus the control-plane's
            // own streaming push which writes the equivalent 'OK' — see
            // MetricsService#persistBatchHistory) AND failures (FAILED), which now surface in
            // the feed as error events. Anything still in-flight is excluded.
            return jdbc.query(
                    "SELECT service_name, query_name, batch_id, ended_at, rows_in, rows_out, "
                            + "       committed_snapshot_id, status, error "
                            + "FROM audit.batch_history "
                            + "WHERE status IN ('COMPLETED','OK','FAILED') AND ended_at >= ? "
                            + "ORDER BY ended_at DESC LIMIT " + PER_SOURCE_LIMIT,
                    (rs, n) -> batchToEvent(rs), ts(from));
        } catch (Exception e) {
            log.warn("events: batch_history read failed: {}", e.toString());
            return List.of();
        }
    }

    private EventDto batchToEvent(ResultSet rs) throws SQLException {
        String service = rs.getString("service_name");
        String query = rs.getString("query_name");
        String batchId = rs.getString("batch_id");
        Instant ended = instant(odt(rs, "ended_at"));
        Long rowsOut = nullableLong(rs, "rows_out");
        Long rowsIn = nullableLong(rs, "rows_in");
        String snapshot = rs.getString("committed_snapshot_id");
        String status = rs.getString("status");
        String error = rs.getString("error");

        String layer = medallionLayer(service, query);
        String node = firstNonBlank(service, query);
        String id = "bh:" + service + ":" + query + ":" + batchId;

        if (status != null && status.equalsIgnoreCase("FAILED")) {
            String detail = (error != null && !error.isBlank()) ? truncate(error, 200) : "batch failed";
            return new EventDto(
                    id,
                    ended,
                    "error",
                    "ERROR",
                    "error",
                    node,
                    null,
                    query,
                    capitalize(layer) + " commit failed · " + node,
                    detail,
                    dedupeKeyOr(id));
        }

        String type = switch (layer) {
            case "gold" -> "gold_commit";
            case "silver" -> "silver_commit";
            default -> "bronze_commit";
        };
        Long rows = rowsOut != null ? rowsOut : rowsIn;
        String detail = (rows != null ? (formatRows(rows) + " rows committed") : "batch committed")
                + (snapshot != null && !snapshot.isBlank() ? " · snapshot " + snapshot : "");
        return new EventDto(
                id,
                ended,
                type,
                "INFO",
                categoryFor(type, "INFO"),
                node,
                null,
                query,
                capitalize(layer) + " commit · " + node,
                detail,
                dedupeKeyOr(id));
    }

    // =====================================================================
    //  audit.dlq_events
    // =====================================================================

    private List<EventDto> fromDlq(OffsetDateTime from) {
        if (jdbc == null) {
            return List.of();
        }
        try {
            return jdbc.query(
                    "SELECT id, service_name, source_bronze_table, resource_type, natural_key, "
                            + "       validation_errors, event_ts "
                            + "FROM audit.dlq_events WHERE event_ts >= ? "
                            + "ORDER BY event_ts DESC LIMIT " + PER_SOURCE_LIMIT,
                    (rs, n) -> {
                        String service = rs.getString("service_name");
                        String resource = rs.getString("resource_type");
                        String srcTable = rs.getString("source_bronze_table");
                        String naturalKey = rs.getString("natural_key");
                        String errs = rs.getString("validation_errors");
                        String node = firstNonBlank(service, srcTable, resource);
                        String detail = "rejected"
                                + (resource != null ? " " + resource : "")
                                + (naturalKey != null ? " [" + naturalKey + "]" : "")
                                + (errs != null && !errs.isBlank() ? ": " + truncate(errs, 160) : "");
                        String id = "dlq:" + rs.getLong("id");
                        return new EventDto(
                                id,
                                instant(odt(rs, "event_ts")),
                                "dlq",
                                "WARN",
                                categoryFor("dlq", "WARN"),
                                node,
                                null,
                                srcTable,
                                "DLQ · " + node,
                                detail,
                                dedupeKeyOr(id));
                    }, ts(from));
        } catch (Exception e) {
            log.warn("events: dlq_events read failed: {}", e.toString());
            return List.of();
        }
    }

    // =====================================================================
    //  audit.schema_evolution
    // =====================================================================

    private List<EventDto> fromSchemaEvolution(OffsetDateTime from) {
        if (jdbc == null) {
            return List.of();
        }
        try {
            return jdbc.query(
                    "SELECT id, table_name, change_type, column_name, old_type, new_type, "
                            + "       detected_by, event_ts "
                            + "FROM audit.schema_evolution WHERE event_ts >= ? "
                            + "ORDER BY event_ts DESC LIMIT " + PER_SOURCE_LIMIT,
                    (rs, n) -> {
                        String table = rs.getString("table_name");
                        String change = rs.getString("change_type");
                        String column = rs.getString("column_name");
                        String oldType = rs.getString("old_type");
                        String newType = rs.getString("new_type");
                        StringBuilder detail = new StringBuilder();
                        detail.append(change == null ? "schema change" : change.toLowerCase());
                        if (column != null) {
                            detail.append(" ").append(column);
                        }
                        if (oldType != null || newType != null) {
                            detail.append(" (").append(oldType == null ? "?" : oldType)
                                    .append(" → ").append(newType == null ? "?" : newType).append(")");
                        }
                        String id = "se:" + rs.getLong("id");
                        return new EventDto(
                                id,
                                instant(odt(rs, "event_ts")),
                                "schema_evolution",
                                "WARN",
                                categoryFor("schema_evolution", "WARN"),
                                table,
                                null,
                                table,
                                "Schema change · " + table,
                                detail.toString(),
                                dedupeKeyOr(id));
                    }, ts(from));
        } catch (Exception e) {
            log.warn("events: schema_evolution read failed: {}", e.toString());
            return List.of();
        }
    }

    // =====================================================================
    //  audit.job_lifecycle
    // =====================================================================

    private List<EventDto> fromJobLifecycle(OffsetDateTime from) {
        if (jdbc == null) {
            return List.of();
        }
        try {
            return jdbc.query(
                    "SELECT id, job_id, action, actor, outcome, detail, event_ts "
                            + "FROM audit.job_lifecycle WHERE event_ts >= ? "
                            + "ORDER BY event_ts DESC LIMIT " + PER_SOURCE_LIMIT,
                    (rs, n) -> {
                        String jobId = rs.getString("job_id");
                        String action = rs.getString("action");
                        String actor = rs.getString("actor");
                        String outcome = rs.getString("outcome");
                        String detailCol = rs.getString("detail");
                        boolean failed = outcome != null
                                && (outcome.equalsIgnoreCase("FAILED") || outcome.equalsIgnoreCase("ERROR"));
                        StringBuilder detail = new StringBuilder();
                        detail.append(action == null ? "action" : action.toLowerCase());
                        if (actor != null) {
                            detail.append(" by ").append(actor);
                        }
                        if (outcome != null) {
                            detail.append(" → ").append(outcome.toLowerCase());
                        }
                        if (detailCol != null && !detailCol.isBlank()) {
                            detail.append(" · ").append(truncate(detailCol, 120));
                        }
                        String type = failed ? "error" : "job_lifecycle";
                        String severity = failed ? "ERROR" : "INFO";
                        String id = "jl:" + rs.getLong("id");
                        return new EventDto(
                                id,
                                instant(odt(rs, "event_ts")),
                                type,
                                severity,
                                categoryFor(type, severity),
                                jobId,
                                null,
                                null,
                                capitalize(action) + " · " + jobId,
                                detail.toString(),
                                dedupeKeyOr(id));
                    }, ts(from));
        } catch (Exception e) {
            log.warn("events: job_lifecycle read failed: {}", e.toString());
            return List.of();
        }
    }

    // =====================================================================
    //  audit.replay_log  (pointer replay actions issued from the UI)
    // =====================================================================

    private List<EventDto> fromReplayLog(OffsetDateTime from) {
        if (jdbc == null) {
            return List.of();
        }
        try {
            return jdbc.query(
                    "SELECT id, dataset_id, ingest_mode, actor, outcome, event_ts "
                            + "FROM audit.replay_log WHERE event_ts >= ? "
                            + "ORDER BY event_ts DESC LIMIT " + PER_SOURCE_LIMIT,
                    (rs, n) -> {
                        String datasetId = rs.getString("dataset_id");
                        String ingestMode = rs.getString("ingest_mode");
                        String actor = rs.getString("actor");
                        String outcome = rs.getString("outcome");
                        boolean failed = outcome != null
                                && (outcome.equalsIgnoreCase("FAILED") || outcome.equalsIgnoreCase("ERROR"));
                        String node = firstNonBlank(datasetId, actor);
                        StringBuilder detail = new StringBuilder("replay");
                        if (ingestMode != null && !ingestMode.isBlank()) {
                            detail.append(" (").append(ingestMode.toLowerCase()).append(")");
                        }
                        if (actor != null) {
                            detail.append(" by ").append(actor);
                        }
                        if (outcome != null) {
                            detail.append(" → ").append(outcome.toLowerCase());
                        }
                        String id = "rp:" + rs.getLong("id");
                        return new EventDto(
                                id,
                                instant(odt(rs, "event_ts")),
                                "replay",
                                failed ? "ERROR" : "INFO",
                                replayCategory(outcome),
                                node,
                                datasetId,
                                null,
                                "Replay · " + (node == null ? "dataset" : node),
                                detail.toString(),
                                dedupeKeyOr(id));
                    }, ts(from));
        } catch (Exception e) {
            log.warn("events: replay_log read failed: {}", e.toString());
            return List.of();
        }
    }

    // =====================================================================
    //  category + dedupe derivation (server-side, per the notification contract)
    // =====================================================================

    /**
     * Maps a logical UI {@code type} (+severity) to the notification bucket the bell
     * badge groups by: {@code error | success | warning | info}.
     *
     * <p>ERROR/FATAL severity always wins ({@code error}); otherwise the type decides:
     * the three medallion commits and a successful {@code replay} are {@code success};
     * {@code dlq} / {@code schema_evolution} are {@code warning}; everything else
     * ({@code maintenance}, non-failed {@code job_lifecycle}, requested {@code replay})
     * is {@code info}. {@code replay} category is resolved by its outcome in
     * {@link #replayCategory} before this is consulted, so it is treated as {@code info}
     * here as a safe default.
     */
    static String categoryFor(@Nullable String type, @Nullable String severity) {
        if (isError(severity)) {
            return "error";
        }
        String t = type == null ? "" : type.toLowerCase();
        return switch (t) {
            case "error" -> "error";
            case "bronze_commit", "silver_commit", "gold_commit" -> "success";
            case "dlq", "schema_evolution" -> "warning";
            default -> "info";
        };
    }

    /**
     * Category for an {@code audit.replay_log} row, which {@link #categoryFor} cannot derive
     * from type+severity alone: a FAILED outcome is {@code error}, a terminal
     * PUBLISHED/REPLAYED/COMPLETED outcome is {@code success}, and a still-pending
     * REQUESTED (or unknown) outcome is {@code info}.
     */
    static String replayCategory(@Nullable String outcome) {
        if (outcome == null || outcome.isBlank()) {
            return "info";
        }
        String o = outcome.toUpperCase();
        if (o.equals("FAILED") || o.equals("ERROR")) {
            return "error";
        }
        if (o.equals("PUBLISHED") || o.equals("REPLAYED") || o.equals("COMPLETED") || o.equals("OK")) {
            return "success";
        }
        return "info";
    }

    /** Stable read-state key the UI keys "seen/unseen" on; defaults to the event id. */
    private static String dedupeKeyOr(String id) {
        return id;
    }

    // =====================================================================
    //  mapping helpers
    // =====================================================================

    private static String titleForEvent(AuditEvent r, String type) {
        String node = firstNonBlank(r.getServiceName(), r.getTableName(), r.getDatasetId());
        if ("error".equals(type)) {
            return "Error · " + (node == null ? r.getEventType() : node);
        }
        String pretty = switch (type) {
            case "bronze_commit" -> "Bronze commit";
            case "silver_commit" -> "Silver commit";
            case "gold_commit" -> "Gold commit";
            case "maintenance" -> "Maintenance";
            case "schema_evolution" -> "Schema change";
            case "dlq" -> "DLQ";
            case "replay" -> "Replay";
            case "job_lifecycle" -> "Job";
            default -> humanize(r.getEventType());
        };
        return node == null ? pretty : pretty + " · " + node;
    }

    private static String detailForEvent(AuditEvent r) {
        Map<String, Object> p = r.getPayload();
        if (p != null) {
            Object error = p.get("error");
            if (error != null) {
                return truncate(String.valueOf(error), 200);
            }
            Object msg = p.get("message");
            if (msg != null) {
                return truncate(String.valueOf(msg), 200);
            }
            Object rows = p.containsKey("rowsOut") ? p.get("rowsOut") : p.get("rows");
            if (rows != null) {
                return rows + " rows";
            }
        }
        return humanize(r.getEventType());
    }

    /** Infer the medallion layer from a batch's service/query identifiers. */
    static String medallionLayer(@Nullable String service, @Nullable String query) {
        String s = (service == null ? "" : service.toLowerCase());
        String q = (query == null ? "" : query.toLowerCase());
        if (s.contains("gold") || q.contains("gold") || q.startsWith("gold.")) return "gold";
        if (s.contains("silver") || q.contains("silver") || q.startsWith("silver.")) return "silver";
        return "bronze";
    }

    private static boolean isError(@Nullable String severity) {
        return severity != null
                && (severity.equalsIgnoreCase("ERROR") || severity.equalsIgnoreCase("FATAL"));
    }

    private static String severityOrInfo(@Nullable String severity) {
        return (severity == null || severity.isBlank()) ? "INFO" : severity.toUpperCase();
    }

    @Nullable
    private static String firstNonBlank(String... vals) {
        for (String v : vals) {
            if (v != null && !v.isBlank()) {
                return v;
            }
        }
        return null;
    }

    private static String humanize(@Nullable String eventType) {
        if (eventType == null || eventType.isBlank()) {
            return "event";
        }
        return eventType.replace('_', ' ').toLowerCase();
    }

    private static String capitalize(@Nullable String s) {
        if (s == null || s.isBlank()) {
            return "";
        }
        String lower = s.toLowerCase();
        return Character.toUpperCase(lower.charAt(0)) + lower.substring(1);
    }

    private static String formatRows(long rows) {
        if (rows >= 1_000_000) {
            return String.format("%.1fM", rows / 1_000_000.0);
        }
        if (rows >= 1_000) {
            return String.format("%.1fK", rows / 1_000.0);
        }
        return Long.toString(rows);
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return null;
        }
        return s.length() <= max ? s : s.substring(0, max) + "…";
    }

    // ---- JDBC type helpers (mirror AuditService for cross-driver safety) ----

    @Nullable
    private static Instant instant(@Nullable OffsetDateTime odt) {
        return odt == null ? null : odt.toInstant();
    }

    @Nullable
    private static Timestamp ts(@Nullable OffsetDateTime odt) {
        return odt == null ? null : Timestamp.from(odt.toInstant());
    }

    @Nullable
    private static OffsetDateTime odt(ResultSet rs, String col) throws SQLException {
        try {
            OffsetDateTime v = rs.getObject(col, OffsetDateTime.class);
            if (v != null || rs.wasNull()) {
                return v;
            }
        } catch (SQLException ignored) {
            // driver lacks OffsetDateTime extraction — fall through to Timestamp
        }
        Timestamp t = rs.getTimestamp(col);
        return t == null ? null : t.toInstant().atOffset(ZoneOffset.UTC);
    }

    @Nullable
    private static Long nullableLong(ResultSet rs, String col) throws SQLException {
        long v = rs.getLong(col);
        return rs.wasNull() ? null : v;
    }
}
