package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record QueryRequest(
        @NotBlank
        @Size(max = 64_000, message = "SQL exceeds 64KB limit")
        String sql,

        @Min(1)
        Integer limit,

        @Min(1)
        Long timeoutMs,

        /** Optional Trino session catalog override (defaults to 'lakehouse'). */
        String catalog,
        /** Optional default schema (defaults to 'bronze'). */
        String schema,

        /** Optional Iceberg time-travel hints (also accepted by /query/time-travel). */
        Long asOfSnapshotId,
        String asOfTimestamp
) {}
