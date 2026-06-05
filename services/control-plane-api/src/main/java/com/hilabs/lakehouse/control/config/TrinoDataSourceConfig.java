package com.hilabs.lakehouse.control.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.sql.Driver;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * Lightweight pooled {@link DataSource} for Trino. Hikari is intentionally
 * avoided here because Trino's JDBC driver is short-lived (connect = HTTP
 * session) and Hikari's leak detector spews on every query. Instead we keep
 * a soft pool of {@link Connection}s — fall back to fresh connect when empty.
 *
 * <p>Tuned by {@code trino.pool.*} in application.yml.
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class TrinoDataSourceConfig {

    private final TrinoProps props;

    @Bean(destroyMethod = "shutdown")
    public TrinoConnectionPool trinoConnectionPool() throws Exception {
        Class.forName("io.trino.jdbc.TrinoDriver");
        log.info("Trino connection pool ready url='{}' user='{}' maxSize={}",
                props.getJdbc().getUrl(), props.getJdbc().getUser(), props.getPool().getMaximumSize());
        return new TrinoConnectionPool(props);
    }

    /**
     * Tiny home-grown pool, deliberately not a full Hikari (Trino sessions are
     * cheap-ish to create and Hikari's keep-alive paths don't fit Trino's HTTP
     * semantics).
     */
    public static class TrinoConnectionPool {
        private final TrinoProps props;
        private final ConcurrentLinkedQueue<Connection> idle = new ConcurrentLinkedQueue<>();
        private volatile boolean closed = false;

        public TrinoConnectionPool(TrinoProps props) {
            this.props = props;
        }

        public Connection acquire() throws SQLException {
            Connection c = idle.poll();
            if (c != null && !c.isClosed()) {
                return c;
            }
            return openNew();
        }

        public void release(Connection c) {
            if (closed || c == null) return;
            try {
                if (c.isClosed()) return;
            } catch (SQLException ignored) {
                return;
            }
            if (idle.size() >= props.getPool().getMaximumSize()) {
                try { c.close(); } catch (SQLException ignored) {}
                return;
            }
            idle.offer(c);
        }

        public TrinoProps getProps() {
            return props;
        }

        private Connection openNew() throws SQLException {
            Driver driver = new io.trino.jdbc.TrinoDriver();
            Properties p = new Properties();
            if (props.getJdbc().getUser() != null) p.setProperty("user", props.getJdbc().getUser());
            if (props.getJdbc().getPassword() != null && !props.getJdbc().getPassword().isEmpty()) {
                p.setProperty("password", props.getJdbc().getPassword());
            }
            Connection c = driver.connect(props.getJdbc().getUrl(), p);
            if (c == null) {
                throw new SQLException("Trino driver returned null connection for url=" + props.getJdbc().getUrl());
            }
            return c;
        }

        public void shutdown() {
            closed = true;
            Connection c;
            while ((c = idle.poll()) != null) {
                try { c.close(); } catch (SQLException ignored) {}
            }
        }
    }
}
