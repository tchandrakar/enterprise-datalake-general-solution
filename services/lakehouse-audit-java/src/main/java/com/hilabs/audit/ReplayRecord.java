package com.hilabs.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Row of {@code audit.replay_log} — a (re-)ingest / replay of a payload pointer.
 *
 * <pre>
 * audit.replay_log(
 *   id BIGSERIAL PRIMARY KEY,
 *   dataset_id TEXT,
 *   s3_path TEXT,
 *   ingest_mode TEXT,
 *   event_id UUID,
 *   actor TEXT,
 *   outcome TEXT,
 *   event_ts TIMESTAMPTZ NOT NULL DEFAULT now())
 * </pre>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReplayRecord {

    private Long id;
    private String datasetId;
    private String s3Path;
    /** full_snapshot | delta | append. */
    private String ingestMode;
    private UUID eventId;
    private String actor;
    private String outcome;
    private OffsetDateTime eventTs;
}
