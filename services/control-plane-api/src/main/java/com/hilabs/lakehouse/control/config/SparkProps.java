package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "spark")
public class SparkProps {

    private Master master = new Master();

    @Data
    public static class Master {
        /** Standalone master REST submit API, e.g. http://spark-master:6066 */
        private String url = "http://localhost:6066";
        /** Standalone master Web UI, used to read /json for app list. */
        private String webUi = "http://localhost:8080";
        private long timeoutMs = 8_000L;
    }
}
