package com.hilabs.producer.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;

/**
 * Wire-level pointer envelope. The Jackson serialization is the contract between
 * producer-svc and every bronze Spark Structured Streaming job, validated against
 * {@code schemas/pointer-message.schema.json} before publish.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
        "schema_version",
        "event_id",
        "producer_id",
        "dataset_id",
        "dataset_version",
        "s3_path",
        "format",
        "primary_file_in_zip",
        "schema_hint_uri",
        "row_count_hint",
        "checksum_md5",
        "event_ts",
        "ingest_mode"
})
public class PointerMessage {

    public static final String CURRENT_SCHEMA_VERSION = "1.0";

    @NotBlank
    @Pattern(regexp = "^1\\.0$")
    @JsonProperty("schema_version")
    private String schemaVersion;

    @NotBlank
    @Pattern(regexp = "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    @JsonProperty("event_id")
    private String eventId;

    @NotBlank
    @Size(min = 1, max = 256)
    @JsonProperty("producer_id")
    private String producerId;

    @NotBlank
    @JsonProperty("dataset_id")
    private String datasetId;

    @NotBlank
    @Size(min = 1, max = 128)
    @JsonProperty("dataset_version")
    private String datasetVersion;

    @NotBlank
    @Pattern(regexp = "^s3a?://[a-z0-9][a-z0-9\\.-]{1,61}[a-z0-9]/.+")
    @JsonProperty("s3_path")
    private String s3Path;

    @NotBlank
    @JsonProperty("format")
    private String format;

    @JsonProperty("primary_file_in_zip")
    private String primaryFileInZip;

    @JsonProperty("schema_hint_uri")
    private String schemaHintUri;

    @PositiveOrZero
    @JsonProperty("row_count_hint")
    private Long rowCountHint;

    @NotBlank
    @Pattern(regexp = "^[a-f0-9]{32}$")
    @JsonProperty("checksum_md5")
    private String checksumMd5;

    @NotNull
    @JsonProperty("event_ts")
    private OffsetDateTime eventTs;

    @NotNull
    @JsonProperty("ingest_mode")
    private IngestMode ingestMode;
}
