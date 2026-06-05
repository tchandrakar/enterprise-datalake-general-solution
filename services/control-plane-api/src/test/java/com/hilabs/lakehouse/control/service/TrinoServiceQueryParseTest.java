package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.config.TrinoProps;
import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.QueryRequest;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises the pure-function parts of TrinoService — validation, limit
 * injection, time-travel rewrite — without bringing up an actual Trino
 * connection pool.
 */
class TrinoServiceQueryParseTest {

    private static TrinoService trino;

    @BeforeAll
    static void setup() {
        TrinoProps props = new TrinoProps();
        props.getQuery().setDefaultLimit(100);
        props.getQuery().setMaxLimit(1000);
        // pool is unused for these tests
        trino = new TrinoService(null, props);
    }

    @Test
    void selectIsAccepted_andLimitIsInjected() {
        String sql = trino.__testValidate(new QueryRequest(
                "SELECT a, b FROM bronze.nppes_npi", null, null, null, null, null, null));
        assertTrue(sql.toUpperCase().endsWith("LIMIT 100"), "default limit should be appended: " + sql);
    }

    @Test
    void existingLimitIsRespected() {
        String sql = trino.__testValidate(new QueryRequest(
                "SELECT 1 FROM x LIMIT 5", null, null, null, null, null, null));
        assertEquals(1, countOccurrences(sql.toUpperCase(), "LIMIT"),
                "should not add second LIMIT: " + sql);
    }

    @Test
    void limitIsClampedToMax() {
        String sql = trino.__testValidate(new QueryRequest(
                "SELECT a FROM t", 999_999, null, null, null, null, null));
        assertTrue(sql.endsWith("LIMIT 1000"), "limit must be clamped to max: " + sql);
    }

    @Test
    void emptySqlIsRejected() {
        assertThrows(BadRequestException.class, () -> trino.__testValidate(
                new QueryRequest("   ", null, null, null, null, null, null)));
    }

    @Test
    void deleteIsRejected() {
        assertThrows(BadRequestException.class, () -> trino.__testValidate(
                new QueryRequest("DELETE FROM t", null, null, null, null, null, null)));
    }

    @Test
    void insertIsRejected() {
        assertThrows(BadRequestException.class, () -> trino.__testValidate(
                new QueryRequest("INSERT INTO t VALUES (1)", null, null, null, null, null, null)));
    }

    @Test
    void embeddedDropIsRejected() {
        assertThrows(BadRequestException.class, () -> trino.__testValidate(
                new QueryRequest("SELECT 1; DROP TABLE t", null, null, null, null, null, null)));
    }

    @Test
    void embeddedForbiddenKeywordIsRejected() {
        assertThrows(BadRequestException.class, () -> trino.__testValidate(
                new QueryRequest("SELECT 1 UNION ALL DELETE FROM x", null, null, null, null, null, null)));
    }

    @Test
    void showIsAccepted() {
        String sql = trino.__testValidate(new QueryRequest(
                "SHOW SCHEMAS FROM lakehouse", null, null, null, null, null, null));
        assertNotNull(sql);
    }

    @Test
    void timeTravelBuildsVersionAsOf() {
        String rewritten = trino.__testBuildTimeTravelSql(
                "SELECT * FROM bronze.nppes_npi WHERE state='OR'", 12345L, null);
        assertTrue(rewritten.contains("FOR VERSION AS OF 12345"), rewritten);
    }

    @Test
    void timeTravelBuildsTimestampAsOf() {
        String rewritten = trino.__testBuildTimeTravelSql(
                "SELECT * FROM bronze.nppes_npi", null, "2026-05-01T00:00:00Z");
        assertTrue(rewritten.contains("FOR TIMESTAMP AS OF TIMESTAMP '2026-05-01T00:00:00Z'"), rewritten);
    }

    @Test
    void timeTravelRejectsBothMissing() {
        assertThrows(BadRequestException.class, () -> trino.__testBuildTimeTravelSql(
                "SELECT 1 FROM t", null, null));
    }

    @Test
    void timeTravelRejectsExistingAsOf() {
        assertThrows(BadRequestException.class, () -> trino.__testBuildTimeTravelSql(
                "SELECT * FROM bronze.nppes_npi FOR VERSION AS OF 9", 5L, null));
    }

    @Test
    void timeTravelRequiresFromClause() {
        assertThrows(BadRequestException.class, () -> trino.__testBuildTimeTravelSql(
                "VALUES 1", 5L, null));
    }

    private static int countOccurrences(String haystack, String needle) {
        int idx = 0, count = 0;
        while ((idx = haystack.indexOf(needle, idx)) >= 0) { count++; idx += needle.length(); }
        return count;
    }
}
