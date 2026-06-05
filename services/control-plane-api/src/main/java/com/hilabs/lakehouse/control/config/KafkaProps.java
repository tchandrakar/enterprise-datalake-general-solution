package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Typed binding of the {@code kafka.*} block in application.yml.
 */
@Data
@Component
@ConfigurationProperties(prefix = "kafka")
public class KafkaProps {

    private String bootstrapServers = "localhost:9092";

    /** Logical name -> topic name. Order is preserved for the UI. */
    private Map<String, String> topics = new LinkedHashMap<>();

    private Admin admin = new Admin();
    private Peek peek = new Peek();

    @Data
    public static class Admin {
        private long requestTimeoutMs = 10_000L;
    }

    @Data
    public static class Peek {
        private long pollTimeoutMs = 1_500L;
        private int maxRecords = 50;
    }
}
