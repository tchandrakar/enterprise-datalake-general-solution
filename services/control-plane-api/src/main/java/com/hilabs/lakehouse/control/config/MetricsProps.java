package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "metrics")
public class MetricsProps {

    private RingBuffer ringBuffer = new RingBuffer();
    private int defaultWindowMinutes = 15;

    @Data
    public static class RingBuffer {
        private int capacityPerNode = 720;
    }
}
