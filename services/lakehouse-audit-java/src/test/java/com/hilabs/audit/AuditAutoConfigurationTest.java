package com.hilabs.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Exercises {@link AuditAutoConfiguration}'s bean factory methods directly (no Spring Boot
 * test harness needed) to lock in the wiring contract:
 *
 * <ul>
 *   <li>blank {@code AUDIT_JDBC_URL} ⇒ null datasource + null template ⇒ disabled (no-op)
 *       {@link AuditService};</li>
 *   <li>{@code AUDIT_ENABLED=false} ⇒ disabled regardless of url;</li>
 *   <li>a populated url ⇒ a real Hikari pool + an enabled {@link AuditService};</li>
 *   <li>the {@code auditObjectMapper} is always created.</li>
 * </ul>
 */
class AuditAutoConfigurationTest {

    private final AuditAutoConfiguration cfg = new AuditAutoConfiguration();

    private static StandardEnvironment env(Map<String, Object> props) {
        StandardEnvironment e = new StandardEnvironment();
        e.getPropertySources().addFirst(new MapPropertySource("test", props));
        return e;
    }

    @Test
    void blankUrl_yieldsDisabledNoOpService() {
        StandardEnvironment e = env(Map.of()); // nothing set
        DataSource ds = cfg.auditDataSource(e);
        JdbcTemplate jt = cfg.auditJdbcTemplate(ds);
        AuditService svc = cfg.auditService(jt, cfg.auditObjectMapper());

        assertThat(ds).isNull();
        assertThat(jt).isNull();
        assertThat(svc.isEnabled()).isFalse();
        // A write on the disabled service must be a harmless no-op.
        svc.logEvent("svc", "T", "INFO", null, null, null);
    }

    @Test
    void enabledFalse_disablesEvenWithUrl() {
        StandardEnvironment e = env(Map.of(
                "AUDIT_JDBC_URL", "jdbc:postgresql://localhost:5432/audit_log",
                "AUDIT_ENABLED", "false"));
        DataSource ds = cfg.auditDataSource(e);

        assertThat(ds).isNull();
        assertThat(cfg.auditService(cfg.auditJdbcTemplate(ds), cfg.auditObjectMapper()).isEnabled())
                .isFalse();
    }

    @Test
    void populatedUrl_buildsHikariPoolAndEnabledService() {
        // Use an H2 url so building the pool never reaches out to a real Postgres.
        StandardEnvironment e = env(Map.of(
                "AUDIT_JDBC_URL", "jdbc:h2:mem:autocfg;DB_CLOSE_DELAY=-1",
                "AUDIT_JDBC_USER", "sa",
                "AUDIT_JDBC_PASSWORD", "",
                "AUDIT_POOL_SIZE", "4"));
        DataSource ds = cfg.auditDataSource(e);
        try {
            assertThat(ds).isInstanceOf(HikariDataSource.class);
            assertThat(((HikariDataSource) ds).getMaximumPoolSize()).isEqualTo(4);

            JdbcTemplate jt = cfg.auditJdbcTemplate(ds);
            AuditService svc = cfg.auditService(jt, cfg.auditObjectMapper());
            assertThat(jt).isNotNull();
            assertThat(svc.isEnabled()).isTrue();
        } finally {
            if (ds instanceof HikariDataSource h) {
                h.close();
            }
        }
    }

    @Test
    void auditObjectMapper_isCreated() {
        ObjectMapper m = cfg.auditObjectMapper();
        assertThat(m).isNotNull();
        // JavaTimeModule registered ⇒ it can serialize a java.time type without failing.
        assertThat(m.canSerialize(java.time.OffsetDateTime.class)).isTrue();
    }
}
