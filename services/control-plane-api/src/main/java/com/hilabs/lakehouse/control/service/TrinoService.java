package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.config.TrinoDataSourceConfig.TrinoConnectionPool;
import com.hilabs.lakehouse.control.config.TrinoProps;
import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.QueryRequest;
import com.hilabs.lakehouse.control.model.QueryResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reactive-friendly wrapper around the Trino JDBC driver:
 *
 * <ul>
 *   <li>{@link #execute(QueryRequest)} runs the SQL synchronously and returns
 *       a fully materialised {@link QueryResponse}. The reactive controller
 *       wraps this in a {@code Mono.fromCallable}.</li>
 *   <li>{@link #cancel(String)} kills an in-flight statement by queryId.</li>
 *   <li>{@link #buildTimeTravelSql} rewrites a base query with the Iceberg
 *       {@code FOR VERSION AS OF} / {@code FOR TIMESTAMP AS OF} suffix.</li>
 * </ul>
 *
 * <p>For the POC we keep at most one active statement per queryId; once a
 * call returns the entry stays for a short cool-down period so that polling
 * GET /query/{id}/status keeps reporting FINISHED.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TrinoService {

    private static final Set<String> ALLOWED_STARTS = Set.of(
            "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "VALUES");
    private static final Set<String> FORBIDDEN_WORDS = Set.of(
            "DELETE", "DROP", "TRUNCATE", "ALTER", "CREATE", "INSERT", "UPDATE",
            "MERGE", "GRANT", "REVOKE", "CALL");

    private final TrinoConnectionPool pool;
    private final TrinoProps props;

    private final ConcurrentHashMap<String, ActiveQuery> active = new ConcurrentHashMap<>();
    private final AtomicLong queryCounter = new AtomicLong();

    private final ExecutorService cancelExec = Executors.newSingleThreadExecutor(daemon("trino-cancel"));

    // ------------------------------------------------------------
    //  Public API
    // ------------------------------------------------------------

    public QueryResponse execute(QueryRequest req) {
        validate(req);
        String queryId = newQueryId();
        int limit = clampLimit(req.limit());
        long timeoutMs = req.timeoutMs() == null ? props.getQuery().getDefaultTimeoutMs() : req.timeoutMs();
        String sql = applyLimit(req.sql(), limit);

        Instant started = Instant.now();
        Connection conn = null;
        Statement stmt = null;
        try {
            conn = pool.acquire();
            applySession(conn, req);
            stmt = conn.createStatement();
            stmt.setQueryTimeout((int) Math.min(Math.max(1L, timeoutMs / 1000), Integer.MAX_VALUE));

            ActiveQuery a = new ActiveQuery(queryId, sql, stmt, conn, started, "RUNNING");
            active.put(queryId, a);

            log.debug("Trino exec queryId={} sql={}", queryId, abbreviate(sql, 240));
            try (ResultSet rs = stmt.executeQuery(sql)) {
                QueryResponse resp = materialise(queryId, sql, rs, started, limit);
                a.state = resp.state();
                return resp;
            }
        } catch (SQLException e) {
            Instant ended = Instant.now();
            log.warn("Trino query failed id={} reason={}", queryId, e.getMessage());
            ActiveQuery a = active.get(queryId);
            if (a != null) { a.state = "FAILED"; a.error = e.getMessage(); }
            return new QueryResponse(
                    queryId, "FAILED",
                    started, ended, ended.toEpochMilli() - started.toEpochMilli(),
                    0, false, List.of(), List.of(),
                    e.getMessage(), sql);
        } finally {
            if (stmt != null) {
                try { stmt.close(); } catch (SQLException ignored) {}
            }
            if (conn != null) pool.release(conn);
            // keep the active-entry for a brief polling window:
            ActiveQuery a = active.get(queryId);
            if (a != null) a.endedAt = Instant.now();
        }
    }

    public QueryResponse status(String queryId) {
        ActiveQuery a = active.get(queryId);
        if (a == null) {
            return new QueryResponse(queryId, "UNKNOWN", null, null, null,
                    null, null, List.of(), List.of(), "queryId not found", null);
        }
        Long duration = a.endedAt == null ? null : a.endedAt.toEpochMilli() - a.startedAt.toEpochMilli();
        return new QueryResponse(queryId, a.state, a.startedAt, a.endedAt, duration,
                null, null, List.of(), List.of(), a.error, a.sql);
    }

    public boolean cancel(String queryId) {
        ActiveQuery a = active.get(queryId);
        if (a == null) return false;
        cancelExec.submit(() -> {
            try {
                if (a.stmt != null && !a.stmt.isClosed()) a.stmt.cancel();
                a.state = "CANCELLED";
                log.info("Cancelled trino queryId={}", queryId);
            } catch (Exception e) {
                log.warn("Cancel trino queryId={} failed: {}", queryId, e.toString());
            }
        });
        return true;
    }

    /**
     * Builds a {@code SELECT ... FROM &lt;tbl&gt; FOR (VERSION|TIMESTAMP) AS OF ...}
     * statement. The base must reference exactly one table identifier — we don't
     * try to be clever here.
     */
    public String buildTimeTravelSql(String baseSql, Long asOfSnapshotId, String asOfTimestamp) {
        if (baseSql == null || baseSql.isBlank()) {
            throw new BadRequestException("baseSql is required");
        }
        if (asOfSnapshotId == null && (asOfTimestamp == null || asOfTimestamp.isBlank())) {
            throw new BadRequestException("either asOfSnapshotId or asOfTimestamp must be provided");
        }
        String suffix;
        if (asOfSnapshotId != null) {
            suffix = " FOR VERSION AS OF " + asOfSnapshotId;
        } else {
            suffix = " FOR TIMESTAMP AS OF TIMESTAMP '" + asOfTimestamp.replace("'", "''") + "'";
        }
        // Heuristic: inject AS OF right after the first FROM-identifier the
        // user wrote. If a FROM with an explicit AS OF already exists, bail.
        String upper = baseSql.toUpperCase(Locale.ROOT);
        if (upper.contains(" FOR VERSION AS OF") || upper.contains(" FOR TIMESTAMP AS OF")) {
            throw new BadRequestException("baseSql already contains a FOR VERSION/TIMESTAMP AS OF clause");
        }
        int fromIdx = upper.indexOf(" FROM ");
        if (fromIdx < 0) throw new BadRequestException("baseSql must contain a FROM clause");
        int afterFrom = fromIdx + " FROM ".length();
        int spaceAfterIdent = indexOfAnyAfter(baseSql, afterFrom, " \t\r\n,;");
        if (spaceAfterIdent < 0) spaceAfterIdent = baseSql.length();
        return baseSql.substring(0, spaceAfterIdent) + suffix + baseSql.substring(spaceAfterIdent);
    }

    // ------------------------------------------------------------
    //  Internals
    // ------------------------------------------------------------

    private QueryResponse materialise(String queryId, String sql, ResultSet rs,
                                      Instant started, int limit) throws SQLException {
        ResultSetMetaData md = rs.getMetaData();
        int colCount = md.getColumnCount();
        List<QueryResponse.ColumnMeta> cols = new ArrayList<>(colCount);
        for (int i = 1; i <= colCount; i++) {
            cols.add(new QueryResponse.ColumnMeta(md.getColumnName(i), md.getColumnTypeName(i)));
        }

        List<List<Object>> rows = new ArrayList<>();
        boolean truncated = false;
        while (rs.next()) {
            if (rows.size() >= limit) { truncated = true; break; }
            List<Object> row = new ArrayList<>(colCount);
            for (int i = 1; i <= colCount; i++) {
                row.add(toJson(rs, i, md.getColumnType(i)));
            }
            rows.add(row);
        }
        Instant ended = Instant.now();
        return new QueryResponse(
                queryId, "FINISHED",
                started, ended, ended.toEpochMilli() - started.toEpochMilli(),
                rows.size(), truncated,
                cols, rows,
                null, sql);
    }

    private static Object toJson(ResultSet rs, int i, int sqlType) throws SQLException {
        Object o = rs.getObject(i);
        if (o == null) return null;
        return switch (sqlType) {
            case Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> {
                Timestamp ts = rs.getTimestamp(i);
                yield ts == null ? null : ts.toInstant().toString();
            }
            case Types.DECIMAL, Types.NUMERIC -> {
                BigDecimal d = rs.getBigDecimal(i);
                yield d == null ? null : d.toPlainString();
            }
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY ->
                    o instanceof byte[] b ? java.util.HexFormat.of().formatHex(b) : o.toString();
            // Complex Trino types (ARRAY / ROW / MAP — pervasive in the FHIR Silver
            // tables: identifier, name, telecom, address, …) come back as
            // io.trino.jdbc.TrinoArray / structs. Jackson cannot bean-serialize those:
            // it walks their getters and calls java.sql.Array.getResultSet(), which the
            // Trino driver does not implement → SQLFeatureNotSupportedException
            // "getResultSet not supported" → HTTP 500. Render Trino's own text form.
            case Types.ARRAY, Types.STRUCT, Types.JAVA_OBJECT, Types.OTHER -> rs.getString(i);
            default -> {
                // Defensive: any other non-scalar/driver-specific value would also break
                // JSON encoding the same way — fall back to its text rendering. Scalars
                // (String/Number/Boolean/Character) pass straight through.
                if (o instanceof Number || o instanceof Boolean
                        || o instanceof String || o instanceof Character) {
                    yield o;
                }
                yield rs.getString(i);
            }
        };
    }

    private void applySession(Connection conn, QueryRequest req) throws SQLException {
        String catalog = req.catalog() != null && !req.catalog().isBlank()
                ? req.catalog() : props.getJdbc().getCatalog();
        String schema = req.schema() != null && !req.schema().isBlank()
                ? req.schema() : props.getJdbc().getDefaultSchema();
        if (catalog != null) {
            try { conn.setCatalog(catalog); } catch (SQLException ignored) { /* trino is happy via URL */ }
        }
        if (schema != null) {
            try { conn.setSchema(schema); } catch (SQLException ignored) {}
        }
    }

    private void validate(QueryRequest req) {
        if (req == null || req.sql() == null || req.sql().isBlank()) {
            throw new BadRequestException("sql is required");
        }
        String trimmed = req.sql().trim();
        // Strip a single trailing semicolon (common from copy-paste); reject any
        // *internal* one, since that signals a stacked-statement attempt.
        String body = trimmed.endsWith(";") ? trimmed.substring(0, trimmed.length() - 1).trim() : trimmed;
        if (body.contains(";")) {
            throw new BadRequestException("multi-statement SQL is not allowed");
        }
        String firstWord = body.split("\\s+", 2)[0].toUpperCase(Locale.ROOT);
        if (!ALLOWED_STARTS.contains(firstWord)) {
            throw new BadRequestException("only " + ALLOWED_STARTS + " statements are allowed; got: " + firstWord);
        }
        String upper = body.toUpperCase(Locale.ROOT);
        for (String forbidden : FORBIDDEN_WORDS) {
            if (upper.matches("(?s).*\\b" + forbidden + "\\b.*")) {
                throw new BadRequestException("statement contains forbidden keyword: " + forbidden);
            }
        }
    }

    private int clampLimit(Integer requested) {
        int def = props.getQuery().getDefaultLimit();
        int max = props.getQuery().getMaxLimit();
        if (requested == null || requested <= 0) return def;
        return Math.min(requested, max);
    }

    /**
     * Adds a {@code LIMIT n} to the outer query if one is not already present
     * (very lightweight heuristic — for the POC).
     */
    private String applyLimit(String sql, int limit) {
        String trimmed = sql.trim();
        while (trimmed.endsWith(";")) trimmed = trimmed.substring(0, trimmed.length() - 1).trim();
        String upper = trimmed.toUpperCase(Locale.ROOT);
        if (upper.matches("(?s).*\\bLIMIT\\s+\\d+\\s*$")) return trimmed;
        if (upper.startsWith("SHOW") || upper.startsWith("DESC") || upper.startsWith("DESCRIBE")) return trimmed;
        return trimmed + " LIMIT " + limit;
    }

    private static int indexOfAnyAfter(String s, int from, String chars) {
        Set<Character> set = new LinkedHashSet<>();
        for (char c : chars.toCharArray()) set.add(c);
        for (int i = from; i < s.length(); i++) {
            if (set.contains(s.charAt(i))) return i;
        }
        return -1;
    }

    private static String abbreviate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "…";
    }

    private String newQueryId() {
        return "q-" + queryCounter.incrementAndGet() + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static ThreadFactory daemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        };
    }

    private static class ActiveQuery {
        final String queryId;
        final String sql;
        final Statement stmt;
        final Connection conn;
        final Instant startedAt;
        volatile Instant endedAt;
        volatile String state;
        volatile String error;
        ActiveQuery(String queryId, String sql, Statement stmt, Connection conn,
                    Instant startedAt, String state) {
            this.queryId = queryId; this.sql = sql; this.stmt = stmt; this.conn = conn;
            this.startedAt = startedAt; this.state = state;
        }
    }

    /** Test-only: used by unit tests that exercise validate/limit logic without a live Trino. */
    public String __testValidate(QueryRequest req) {
        validate(req);
        return applyLimit(req.sql(), clampLimit(req.limit()));
    }

    /** Test-only. */
    public String __testBuildTimeTravelSql(String base, Long asOfSnapshotId, String asOfTimestamp) {
        return buildTimeTravelSql(base, asOfSnapshotId, asOfTimestamp);
    }
}
