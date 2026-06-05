package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "producer")
public class ProducerProps {
    private String baseUrl = "http://localhost:8090";
    private String replayPath = "/api/v1/replay";
    private String pendingPath = "/api/v1/pending";
    private long timeoutMs = 10_000L;
}
