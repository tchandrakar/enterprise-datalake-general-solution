package com.hilabs.producer.config;

import com.hilabs.producer.model.IngestMode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.List;
import java.util.Map;

/**
 * Typed binding of the {@code producer.*} block in application.yml.
 *
 * <p>Captures the watcher root, the filename-pattern -> dataset_id table, the
 * dataset_id -> topic map, and S3 / MinIO connection settings.
 */
@Data
@Validated
@ConfigurationProperties(prefix = "producer")
public class ProducerProperties {

    @NotBlank
    private String producerId;

    @NotNull
    private Watcher watcher = new Watcher();

    @NotNull
    private List<DatasetMapping> datasetMapping = List.of();

    @NotNull
    private Map<String, String> topics = Map.of();

    @NotNull
    private S3 s3 = new S3();

    @NotNull
    private Status status = new Status();

    @Data
    public static class Watcher {
        @NotBlank
        private String root;

        @Positive
        private long quietPeriodMs = 1500;

        @Positive
        private long pollIntervalMs = 500;

        @NotBlank
        private String processedSubdir = "_processed";

        @NotBlank
        private String failedSubdir = "_failed";

        @NotNull
        private List<String> ignoredPatterns = List.of();
    }

    @Data
    public static class DatasetMapping {
        @NotBlank
        private String pattern;

        @NotBlank
        private String datasetId;

        @NotBlank
        private String format;

        @NotNull
        private IngestMode ingestMode;

        private String primaryFileInZip;
    }

    @Data
    public static class S3 {
        @NotBlank
        private String endpoint;

        @NotBlank
        private String region;

        @NotBlank
        private String accessKey;

        @NotBlank
        private String secretKey;

        @NotBlank
        private String bucket;

        private boolean pathStyleAccess = true;
    }

    @Data
    public static class Status {
        @Positive
        private int recentEventBuffer = 10;
    }
}
