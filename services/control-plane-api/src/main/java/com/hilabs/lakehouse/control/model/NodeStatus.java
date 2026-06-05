package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

/**
 * Live status overlay for a single topology node, returned by
 * GET /api/v1/pipeline/status (as a list) and
 * GET /api/v1/pipeline/nodes/{id} (single).
 *
 * @param state         OK | DEGRADED | DOWN | UNKNOWN
 * @param rowsPerSec    moving-avg rows/sec for streaming/table nodes
 * @param lagSeconds    Kafka consumer lag in seconds for streaming nodes
 * @param rowCount      total row count (point-in-time)
 * @param lastSnapshotId Iceberg snapshot id (table nodes only)
 * @param lastUpdated   last activity timestamp
 * @param batchCount    total batches processed since startup
 * @param errorCount    total errors since startup
 * @param details       free-form per-node detail map
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record NodeStatus(
        String nodeId,
        String state,
        Double rowsPerSec,
        Double lagSeconds,
        Long rowCount,
        Long lastSnapshotId,
        Instant lastUpdated,
        Long batchCount,
        Long errorCount,
        Map<String, Object> details
) {
    public static NodeStatus unknown(String nodeId) {
        return new NodeStatus(nodeId, "UNKNOWN", null, null, null, null, null, null, null, null);
    }
}
