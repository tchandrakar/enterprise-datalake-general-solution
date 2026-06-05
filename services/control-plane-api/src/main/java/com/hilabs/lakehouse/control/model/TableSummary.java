package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record TableSummary(
        String namespace,
        String name,
        String location,
        String format,                    // CoW | MoR
        List<ColumnInfo> columns,
        List<String> partitionFields,
        Long currentSnapshotId,
        Instant lastUpdated,
        Long rowCount,
        Long fileCount,
        Long totalSizeBytes,
        Map<String, String> properties
) {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ColumnInfo(
            int id,
            String name,
            String type,
            boolean required,
            String doc
    ) {}
}
