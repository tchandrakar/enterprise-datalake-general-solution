package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "control-plane.db")
public class ControlPlaneDbProps {
    private String url;
    private String user;
    private String password;
    private Pool pool = new Pool();

    @Data
    public static class Pool {
        private int maximumSize = 5;
    }
}
