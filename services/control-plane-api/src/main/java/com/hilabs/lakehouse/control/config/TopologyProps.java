package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "topology")
public class TopologyProps {
    private String resource = "classpath:topology.json";
    private int refreshSeconds = 60;
}
