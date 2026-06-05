package com.hilabs.lakehouse.control.config;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;

/**
 * Tiny non-pooled data source for the {@code control_plane} Postgres DB
 * (audit log: job_runs, ingestion_events, replay_log). Volume here is low
 * (a few writes per minute), so we skip Hikari to keep the dep tree small.
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class ControlPlaneDbConfig {

    private final ControlPlaneDbProps props;
    private DriverManagerDataSource ds;

    @Bean(name = "controlPlaneDataSource")
    public DataSource controlPlaneDataSource() {
        if (props.getUrl() == null || props.getUrl().isBlank()) {
            log.warn("control-plane.db.url not set — audit log writes will be no-ops");
            return null;
        }
        DriverManagerDataSource d = new DriverManagerDataSource(
                props.getUrl(), props.getUser(), props.getPassword());
        d.setDriverClassName("org.postgresql.Driver");
        this.ds = d;
        log.info("Control-plane meta DB ready url='{}'", props.getUrl());
        return d;
    }

    @Bean(name = "controlPlaneJdbc")
    public JdbcTemplate controlPlaneJdbcTemplate() {
        DataSource ds = controlPlaneDataSource();
        return ds == null ? null : new JdbcTemplate(ds);
    }

    @PreDestroy
    public void close() {
        if (ds != null) {
            try { ds.getConnection().close(); } catch (Exception ignored) {}
        }
    }
}
