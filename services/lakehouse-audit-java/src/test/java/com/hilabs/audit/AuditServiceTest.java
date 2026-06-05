package com.hilabs.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two-pronged unit coverage of {@link AuditService}, written to be JDK-agnostic (no
 * bytecode-instrumenting mock framework, so it runs identically on the Java 21 target and a
 * newer host JVM):
 *
 * <ul>
 *   <li>{@link WriteSide} drives the write methods through a hand-rolled recording
 *       {@link JdbcTemplate} subclass and asserts the SQL each issues, that {@code logBatch} on
 *       a failure status also drops a {@code BATCH_FAILED} event, that JDBC exceptions are
 *       swallowed (audit is best-effort), and that a null template makes every call a no-op.</li>
 *   <li>{@link ReadSide} spins up an in-memory H2 database (PostgreSQL-compat mode) with the
 *       audit tables and proves the read helpers + row mappers round-trip real rows.</li>
 * </ul>
 */
class AuditServiceTest {

    private static ObjectMapper mapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }

    /** A JdbcTemplate that records every {@code update(sql, args...)} instead of hitting a DB. */
    static class RecordingJdbcTemplate extends JdbcTemplate {
        final List<String> sqls = new ArrayList<>();
        boolean throwOnUpdate = false;

        @Override
        public int update(String sql, Object... args) {
            sqls.add(sql);
            if (throwOnUpdate) {
                throw new UncategorizedSQLException("test", sql, new SQLException("db down"));
            }
            return 1;
        }

        long countMatching(String fragment) {
            return sqls.stream().filter(s -> s.contains(fragment)).count();
        }
    }

    // =====================================================================
    //  WRITE side — recording JdbcTemplate
    // =====================================================================
    @Nested
    class WriteSide {

        private RecordingJdbcTemplate jdbc;
        private AuditService audit;

        @BeforeEach
        void setUp() {
            jdbc = new RecordingJdbcTemplate();
            audit = new AuditService(jdbc, mapper());
        }

        @Test
        void isEnabled_trueWhenTemplatePresent() {
            assertThat(audit.isEnabled()).isTrue();
        }

        @Test
        void logEvent_issuesInsertIntoAuditEvent() {
            audit.logEvent("producer-svc", "POINTER_PUBLISHED", "INFO",
                    "nppes_npi_monthly", "ingest.events.nppes", Map.of("eventId", "e1"));

            assertThat(jdbc.countMatching("INSERT INTO audit.audit_event")).isEqualTo(1);
        }

        @Test
        void logReplay_issuesInsertIntoReplayLog() {
            audit.logReplay("dac_national", "s3a://warehouse/raw/x.csv", "full_snapshot",
                    UUID.randomUUID(), "tester", "PUBLISHED");

            assertThat(jdbc.countMatching("INSERT INTO audit.replay_log")).isEqualTo(1);
        }

        @Test
        void logJobLifecycle_issuesInsertIntoJobLifecycle() {
            audit.logJobLifecycle("bronze-ingestor", "start", "ops", "SUBMITTED", "submissionId=abc");

            assertThat(jdbc.countMatching("INSERT INTO audit.job_lifecycle")).isEqualTo(1);
        }

        @Test
        void logBatch_onSuccess_writesOnlyBatchHistory() {
            audit.logBatch("bronze-ingestor", "nppes", "42",
                    OffsetDateTime.now().minusSeconds(5), OffsetDateTime.now(),
                    100L, 100L, "OK", null, "snap-1", "snap-2");

            assertThat(jdbc.countMatching("INSERT INTO audit.batch_history")).isEqualTo(1);
            assertThat(jdbc.countMatching("INSERT INTO audit.audit_event")).isZero();
        }

        @Test
        void logBatch_onFailure_alsoWritesBatchFailedEvent() {
            audit.logBatch("bronze-ingestor", "nppes", "43",
                    OffsetDateTime.now().minusSeconds(5), OffsetDateTime.now(),
                    100L, 0L, "FAILED", "boom", null, null);

            assertThat(jdbc.countMatching("INSERT INTO audit.batch_history")).isEqualTo(1);
            assertThat(jdbc.countMatching("INSERT INTO audit.audit_event")).isEqualTo(1);
        }

        @Test
        void writeMethods_swallowJdbcExceptions() {
            jdbc.throwOnUpdate = true;

            // Must not propagate — audit is best-effort.
            audit.logEvent("svc", "T", "INFO", null, null, null);
            audit.logReplay("d", "s3://b/x", "delta", UUID.randomUUID(), "a", "OK");
            audit.logMerge("svc", "silver.practitioner", "b1", 1L, 2L, 0L);

            assertThat(jdbc.sqls).hasSize(3);
        }

        @Test
        void disabledSink_makesEveryWriteANoOp() {
            AuditService disabled = new AuditService(null, mapper());

            assertThat(disabled.isEnabled()).isFalse();
            // None of these may throw despite the absent datasource.
            disabled.logEvent("svc", "T", "INFO", null, null, Map.of("a", 1));
            disabled.logBatch("svc", "q", "b", null, null, null, null, "OK", null, null, null);
            disabled.logReplay("d", "s3://b/x", "delta", UUID.randomUUID(), "a", "OK");
            disabled.logJobLifecycle("j", "start", "a", "OK", null);
            disabled.logMerge("svc", "t", "b", 0L, 0L, 0L);

            assertThat(disabled.recentBatches("svc", null, 10)).isEmpty();
            assertThat(disabled.recentErrors(null)).isEmpty();
            assertThat(disabled.recentEvents(null, null)).isEmpty();
        }
    }

    // =====================================================================
    //  READ side — real H2
    // =====================================================================
    @Nested
    class ReadSide {

        private DriverManagerDataSource ds;
        private JdbcTemplate jdbc;
        private AuditService audit;

        @BeforeEach
        void setUp() {
            ds = new DriverManagerDataSource(
                    "jdbc:h2:mem:audit_" + UUID.randomUUID()
                            + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
                    "sa", "");
            ds.setDriverClassName("org.h2.Driver");
            jdbc = new JdbcTemplate(ds);
            // 'jsonb' is unknown to H2; map payload/detail columns to plain text so the
            // read-side mappers (which parse the column as a JSON string) still exercise.
            jdbc.execute("CREATE SCHEMA IF NOT EXISTS audit");
            jdbc.execute("""
                    CREATE TABLE audit.audit_event (
                      event_id UUID PRIMARY KEY,
                      event_ts TIMESTAMP WITH TIME ZONE NOT NULL,
                      service_name VARCHAR NOT NULL,
                      event_type VARCHAR NOT NULL,
                      severity VARCHAR NOT NULL,
                      dataset_id VARCHAR,
                      table_name VARCHAR,
                      payload VARCHAR,
                      created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now())
                    """);
            jdbc.execute("""
                    CREATE TABLE audit.batch_history (
                      service_name VARCHAR,
                      query_name VARCHAR,
                      batch_id VARCHAR,
                      started_at TIMESTAMP WITH TIME ZONE,
                      ended_at TIMESTAMP WITH TIME ZONE,
                      duration_ms BIGINT,
                      rows_in BIGINT,
                      rows_out BIGINT,
                      status VARCHAR,
                      error VARCHAR,
                      source_snapshot_id VARCHAR,
                      committed_snapshot_id VARCHAR,
                      PRIMARY KEY (service_name, query_name, batch_id))
                    """);
            audit = new AuditService(jdbc, mapper());
        }

        @AfterEach
        void tearDown() {
            jdbc.execute("DROP ALL OBJECTS");
        }

        @Test
        void recentBatches_returnsRowsNewestFirst() {
            insertBatch("bronze-ingestor", "nppes", "1",
                    OffsetDateTime.now(ZoneOffset.UTC).minusMinutes(10), 100L, "OK", null);
            insertBatch("bronze-ingestor", "nppes", "2",
                    OffsetDateTime.now(ZoneOffset.UTC).minusMinutes(1), 200L, "OK", null);
            insertBatch("bronze-ingestor", "dac", "3",
                    OffsetDateTime.now(ZoneOffset.UTC), 50L, "FAILED", "oops");

            List<BatchRecord> all = audit.recentBatches("bronze-ingestor", null, 10);
            assertThat(all).hasSize(3);
            assertThat(all.get(0).getBatchId()).isEqualTo("3"); // newest ended_at first

            List<BatchRecord> nppesOnly = audit.recentBatches("bronze-ingestor", "nppes", 10);
            assertThat(nppesOnly).hasSize(2);
            assertThat(nppesOnly).allSatisfy(b -> assertThat(b.getQueryName()).isEqualTo("nppes"));
            assertThat(nppesOnly.get(0).getBatchId()).isEqualTo("2");
            assertThat(nppesOnly.get(0).getRowsIn()).isEqualTo(200L);
        }

        @Test
        void recentErrors_filtersBySeverityAndSince() {
            insertEvent("INFO", "POINTER_PUBLISHED", OffsetDateTime.now(ZoneOffset.UTC));
            insertEvent("ERROR", "BATCH_FAILED", OffsetDateTime.now(ZoneOffset.UTC));
            insertEvent("FATAL", "CRASH", OffsetDateTime.now(ZoneOffset.UTC).minusHours(3));

            List<ErrorRow> recent = audit.recentErrors(
                    OffsetDateTime.now(ZoneOffset.UTC).minusHours(1));
            assertThat(recent).hasSize(1);
            assertThat(recent.get(0).getSeverity()).isEqualTo("ERROR");
            assertThat(recent.get(0).getEventType()).isEqualTo("BATCH_FAILED");
        }

        @Test
        void recentEvents_parsesJsonPayloadAndFiltersByType() {
            insertEventWithPayload("INFO", "POINTER_PUBLISHED",
                    "{\"datasetId\":\"nppes_npi_monthly\",\"rows\":7}");
            insertEvent("INFO", "REPLAY", OffsetDateTime.now(ZoneOffset.UTC));

            List<AuditEvent> published = audit.recentEvents(
                    OffsetDateTime.now(ZoneOffset.UTC).minusHours(1), List.of("POINTER_PUBLISHED"));
            assertThat(published).hasSize(1);
            assertThat(published.get(0).getPayload()).containsEntry("datasetId", "nppes_npi_monthly");

            List<AuditEvent> allRecent = audit.recentEvents(
                    OffsetDateTime.now(ZoneOffset.UTC).minusHours(1), null);
            assertThat(allRecent).hasSize(2);
        }

        // ---- direct inserts (bypass the async/jsonb write path) ----

        private void insertBatch(String svc, String query, String batchId,
                                 OffsetDateTime endedAt, Long rows, String status, String error) {
            jdbc.update("INSERT INTO audit.batch_history "
                            + "(service_name, query_name, batch_id, started_at, ended_at, duration_ms, "
                            + " rows_in, rows_out, status, error) "
                            + "VALUES (?,?,?,?,?,?,?,?,?,?)",
                    svc, query, batchId,
                    java.sql.Timestamp.from(endedAt.minusSeconds(5).toInstant()),
                    java.sql.Timestamp.from(endedAt.toInstant()),
                    5000L, rows, rows, status, error);
        }

        private void insertEvent(String severity, String type, OffsetDateTime ts) {
            insertEventWithPayload(severity, type, null, ts);
        }

        private void insertEventWithPayload(String severity, String type, String payloadJson) {
            insertEventWithPayload(severity, type, payloadJson, OffsetDateTime.now(ZoneOffset.UTC));
        }

        private void insertEventWithPayload(String severity, String type, String payloadJson,
                                            OffsetDateTime ts) {
            jdbc.update("INSERT INTO audit.audit_event "
                            + "(event_id, event_ts, service_name, event_type, severity, payload, created_at) "
                            + "VALUES (?,?,?,?,?,?,?)",
                    UUID.randomUUID(),
                    java.sql.Timestamp.from(ts.toInstant()),
                    "producer-svc", type, severity, payloadJson,
                    java.sql.Timestamp.from(ts.toInstant()));
        }
    }

    /** Keep an explicit import reference so static analysers don't flag the type as unused. */
    @SuppressWarnings("unused")
    private static final Class<?> KEEP = DataAccessException.class;
}
