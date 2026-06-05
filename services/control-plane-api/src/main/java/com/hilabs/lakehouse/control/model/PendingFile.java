package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record PendingFile(
        String path,
        String fileName,
        Long sizeBytes,
        Instant modifiedAt,
        /** PENDING | PROCESSING | FAILED */
        String state,
        String detectedDatasetId,
        String reason
) {}
