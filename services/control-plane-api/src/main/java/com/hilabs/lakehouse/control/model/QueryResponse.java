package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record QueryResponse(
        String queryId,
        /** PENDING | RUNNING | FINISHED | FAILED | CANCELLED */
        String state,
        Instant startedAt,
        Instant finishedAt,
        Long durationMs,
        Integer rowCount,
        Boolean truncated,
        List<ColumnMeta> columns,
        /** List of column-aligned rows. Each row is {@code List<Object>}. */
        List<List<Object>> rows,
        String errorMessage,
        String sqlExecuted
) {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ColumnMeta(
            String name,
            String type
    ) {}
}
