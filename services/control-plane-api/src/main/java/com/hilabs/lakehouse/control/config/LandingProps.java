package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "landing")
public class LandingProps {
    private String incomingDir = "./landing/incoming";
    private String processedDir = "./landing/_processed";
    private String failedDir = "./landing/_failed";
}
