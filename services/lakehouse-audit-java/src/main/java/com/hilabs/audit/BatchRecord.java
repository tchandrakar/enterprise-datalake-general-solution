package com.hilabs.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;

/**
 * Row of {@code audit.batch_history} — one micro-batch / job run.
 *
 * <p>Composite PK is {@code (service_name, query_name, batch_id)}; writes upsert
 * on that key so a re-posted progress event for the same batch updates in place.
 *
 * <pre>
 * audit.batch_history(
 *   service_name TEXT, query_name TEXT, batch_id TEXT,
 *   started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, duration_ms BIGINT,
 *   rows_in BIGINT, rows_out BIGINT, status TEXT, error TEXT,
 *   source_snapshot_id TEXT, committed_snapshot_id TEXT,
 *   PRIMARY KEY(service_name, query_name, batch_id))
 * </pre>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BatchRecord {

    private String serviceName;
    private String queryName;
    private String batchId;
    private OffsetDateTime startedAt;
    private OffsetDateTime endedAt;
    private Long durationMs;
    private Long rowsIn;
    private Long rowsOut;
    /** OK | FAILED | RUNNING. */
    private String status;
    private String error;
    private String sourceSnapshotId;
    private String committedSnapshotId;
}
