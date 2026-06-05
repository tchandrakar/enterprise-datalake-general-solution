package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Typed binding of the {@code trino.*} block in application.yml.
 */
@Data
@Component
@ConfigurationProperties(prefix = "trino")
public class TrinoProps {

    private Jdbc jdbc = new Jdbc();
    private Pool pool = new Pool();
    private Query query = new Query();

    @Data
    public static class Jdbc {
        private String url;
        private String user = "admin";
        private String password = "";
        private String catalog = "lakehouse";
        private String defaultSchema = "bronze";
    }

    @Data
    public static class Pool {
        private int maximumSize = 10;
        private long connectionTimeoutMs = 10_000L;
        private long idleTimeoutMs = 60_000L;
    }

    @Data
    public static class Query {
        private int defaultLimit = 1_000;
        private int maxLimit = 100_000;
        private long defaultTimeoutMs = 30_000L;
    }
}
