package com.hilabs.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.lang.Nullable;
import org.springframework.scheduling.annotation.EnableAsync;

import javax.sql.DataSource;

/**
 * Spring Boot auto-configuration for the shared audit library.
 *
 * <p>A consuming Spring Boot service activates the whole stack just by adding this jar to
 * its classpath. The auto-configuration then wires three beans, each only if the consumer
 * has not already declared its own:
 *
 * <ol>
 *   <li>{@code auditObjectMapper} — a dedicated, JSR-310-aware {@link ObjectMapper} used only
 *       to (de)serialize JSONB payload columns. Kept separate from the app's primary mapper so
 *       audit serialization can never be perturbed by app-level Jackson customisation.</li>
 *   <li>{@code auditDataSource} / {@code auditJdbcTemplate} — a small dedicated HikariCP pool to
 *       the {@code audit_log} Postgres database, built from {@code AUDIT_JDBC_URL} /
 *       {@code AUDIT_JDBC_USER} / {@code AUDIT_JDBC_PASSWORD} (env or Spring property). If
 *       {@code AUDIT_JDBC_URL} is blank the {@link JdbcTemplate} bean is {@code null} and every
 *       audit call degrades to a logged no-op — audit is strictly best-effort and never on the
 *       critical path of ingestion or job control.</li>
 *   <li>{@link AuditService} — the read/write facade.</li>
 * </ol>
 *
 * <p>A consumer that wants full control (e.g. a different pool, a shared datasource, secrets
 * from a vault) simply declares its own {@code @Bean(name = "auditDataSource")} or
 * {@code @Bean(name = "auditJdbcTemplate")}; the {@link ConditionalOnMissingBean} guards step
 * aside. {@link EnableAsync} is declared here so the {@code @Async} write methods actually run
 * off-thread even in a consumer that has not enabled async itself; if the consumer already has
 * {@code @EnableAsync} Spring treats the duplicate as a no-op.
 *
 * <p>The default values mirror the Scala {@code AuditConfig} and the docker-compose topology
 * (host {@code postgres}, db {@code audit_log}, user {@code audit}).
 */
@AutoConfiguration
@EnableAsync
public class AuditAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AuditAutoConfiguration.class);

    static final String DEFAULT_JDBC_URL = "";
    static final String DEFAULT_JDBC_USER = "audit";
    static final String DEFAULT_JDBC_PASSWORD = "audit_change_me";
    static final int DEFAULT_POOL_SIZE = 2;
    static final long DEFAULT_CONNECT_TIMEOUT_MS = 5_000L;

    /**
     * Dedicated ObjectMapper for audit JSONB columns. Separate from the app mapper on purpose.
     */
    @Bean(name = "auditObjectMapper")
    @ConditionalOnMissingBean(name = "auditObjectMapper")
    public ObjectMapper auditObjectMapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }

    /**
     * Dedicated HikariCP pool to {@code audit_log}. Returns {@code null} (a disabled audit sink)
     * when {@code AUDIT_JDBC_URL} resolves to blank, so the rest of the context still starts.
     */
    @Bean(name = "auditDataSource", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "auditDataSource")
    @Nullable
    public DataSource auditDataSource(Environment env) {
        if (!auditEnabled(env)) {
            log.info("audit.enabled=false — audit sink disabled, all audit writes will be no-ops.");
            return null;
        }
        String url = prop(env, "AUDIT_JDBC_URL", "audit.jdbc.url", DEFAULT_JDBC_URL);
        if (url == null || url.isBlank()) {
            log.warn("AUDIT_JDBC_URL not set — audit datasource absent, all audit writes will be no-ops. "
                    + "Set AUDIT_JDBC_URL (e.g. jdbc:postgresql://postgres:5432/audit_log) to enable persistence.");
            return null;
        }
        String user = prop(env, "AUDIT_JDBC_USER", "audit.jdbc.user", DEFAULT_JDBC_USER);
        String password = prop(env, "AUDIT_JDBC_PASSWORD", "audit.jdbc.password", DEFAULT_JDBC_PASSWORD);
        int poolSize = intProp(env, "AUDIT_POOL_SIZE", "audit.pool-size", DEFAULT_POOL_SIZE);
        long connectTimeout = longProp(env, "AUDIT_CONNECT_TIMEOUT_MS", "audit.connect-timeout-ms",
                DEFAULT_CONNECT_TIMEOUT_MS);

        HikariConfig hc = new HikariConfig();
        hc.setPoolName("audit-pool");
        hc.setJdbcUrl(url);
        hc.setUsername(user);
        hc.setPassword(password);
        hc.setMaximumPoolSize(Math.max(1, poolSize));
        hc.setMinimumIdle(0);
        hc.setConnectionTimeout(Math.max(250L, connectTimeout));
        hc.setInitializationFailTimeout(-1); // never fail context startup on a down audit DB
        hc.setAutoCommit(true);
        log.info("Audit datasource ready url='{}' user='{}' pool={}", url, user, poolSize);
        return new HikariDataSource(hc);
    }

    /**
     * JdbcTemplate over the audit datasource. {@code null} when the datasource is absent, which
     * {@link AuditService} treats as a disabled sink.
     */
    @Bean(name = "auditJdbcTemplate")
    @ConditionalOnMissingBean(name = "auditJdbcTemplate")
    @Nullable
    public JdbcTemplate auditJdbcTemplate(
            @Qualifier("auditDataSource") @Nullable DataSource auditDataSource) {
        return auditDataSource == null ? null : new JdbcTemplate(auditDataSource);
    }

    @Bean
    @ConditionalOnMissingBean(AuditService.class)
    public AuditService auditService(
            @Qualifier("auditJdbcTemplate") @Nullable JdbcTemplate auditJdbcTemplate,
            @Qualifier("auditObjectMapper") ObjectMapper auditObjectMapper) {
        return new AuditService(auditJdbcTemplate, auditObjectMapper);
    }

    // ----------------- env / property helpers -----------------

    private static boolean auditEnabled(Environment env) {
        String v = prop(env, "AUDIT_ENABLED", "audit.enabled", "true");
        if (v == null) {
            return true;
        }
        return switch (v.trim().toLowerCase()) {
            case "false", "0", "no", "off" -> false;
            default -> true;
        };
    }

    /** Prefer the UPPER_SNAKE env-style key, then the dotted Spring key, then the default. */
    @Nullable
    private static String prop(Environment env, String envKey, String springKey, String def) {
        String v = env.getProperty(envKey);
        if (v == null || v.isBlank()) {
            v = env.getProperty(springKey);
        }
        return (v == null || v.isBlank()) ? def : v.trim();
    }

    private static int intProp(Environment env, String envKey, String springKey, int def) {
        String v = prop(env, envKey, springKey, null);
        if (v == null) {
            return def;
        }
        try {
            return Integer.parseInt(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static long longProp(Environment env, String envKey, String springKey, long def) {
        String v = prop(env, envKey, springKey, null);
        if (v == null) {
            return def;
        }
        try {
            return Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }
}
