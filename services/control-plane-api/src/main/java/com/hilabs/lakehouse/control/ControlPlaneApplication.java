package com.hilabs.lakehouse.control;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point for the lakehouse control-plane API.
 *
 * <p>The application is reactive (WebFlux) and serves the pipeline-status-ui
 * via REST polling. Spring's default DataSourceAutoConfiguration is excluded
 * because we wire named Hikari pools by hand (Trino + control_plane meta DB);
 * the shared audit library builds its own {@code audit_log} pool the same way,
 * so the exclusion does not affect it.
 *
 * <p>{@link EnableAsync} backs the audit library's {@code @Async} write methods so
 * audit persistence never blocks a request thread or the metrics-progress push.
 */
@SpringBootApplication(exclude = { DataSourceAutoConfiguration.class })
@EnableScheduling
@EnableAsync
public class ControlPlaneApplication {

    public static void main(String[] args) {
        SpringApplication.run(ControlPlaneApplication.class, args);
    }
}
