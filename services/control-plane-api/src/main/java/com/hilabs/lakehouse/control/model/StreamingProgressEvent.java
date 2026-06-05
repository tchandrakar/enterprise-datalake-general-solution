package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;

/**
 * Subset of a Spark {@code StreamingQueryProgress} JSON document that the
 * Spark apps POST to {@code /internal/metrics/progress}. We intentionally
 * keep the shape small so producers can evolve independently.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record StreamingProgressEvent(
        @JsonProperty("nodeId") String nodeId,
        @JsonProperty("queryId") String queryId,
        @JsonProperty("runId") String runId,
        @JsonProperty("batchId") Long batchId,
        @JsonProperty("ts") Instant ts,
        @JsonProperty("inputRowsPerSecond") Double inputRowsPerSecond,
        @JsonProperty("processedRowsPerSecond") Double processedRowsPerSecond,
        @JsonProperty("numInputRows") Long numInputRows,
        @JsonProperty("batchDurationMs") Long batchDurationMs,
        @JsonProperty("lagSeconds") Double lagSeconds,
        @JsonProperty("rowCount") Long rowCount,
        @JsonProperty("lastSnapshotId") Long lastSnapshotId,
        @JsonProperty("state") String state,
        @JsonProperty("errorMessage") String errorMessage,
        @JsonProperty("sources") Map<String, Object> sources,
        @JsonProperty("sink") Map<String, Object> sink
) {}
