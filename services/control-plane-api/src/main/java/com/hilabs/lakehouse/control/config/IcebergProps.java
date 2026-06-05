package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Typed binding of the {@code iceberg.*} block in application.yml.
 */
@Data
@Component
@ConfigurationProperties(prefix = "iceberg")
public class IcebergProps {

    private Catalog catalog = new Catalog();

    @Data
    public static class Catalog {
        private String name = "lakehouse";
        private Jdbc jdbc = new Jdbc();
        private String warehouse = "s3a://warehouse/";
        private S3 s3 = new S3();
    }

    @Data
    public static class Jdbc {
        private String url;
        private String user;
        private String password;
    }

    @Data
    public static class S3 {
        private String endpoint;
        private String accessKey;
        private String secretKey;
        private String region = "us-east-1";
        private boolean pathStyleAccess = true;
    }
}
