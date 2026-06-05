package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.constraints.NotBlank;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ReplayRequest(
        /** Source dataset_id (e.g. "nppes_npi_monthly"). */
        @NotBlank String datasetId,
        /** Either an existing eventId to re-emit, or the s3 path to a new payload. */
        String eventId,
        String s3Path,
        String datasetVersion,
        /** full_snapshot | delta | append */
        String ingestMode,
        String reason,
        String requestedBy
) {}
