package com.hilabs.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;

/**
 * Row of {@code audit.job_lifecycle} — an operator/system action against a job
 * (start / stop / restart / pause / checkpoint-reset, etc.).
 *
 * <pre>
 * audit.job_lifecycle(
 *   id BIGSERIAL PRIMARY KEY,
 *   job_id TEXT NOT NULL,
 *   action TEXT NOT NULL,
 *   actor TEXT,
 *   outcome TEXT,
 *   detail TEXT,
 *   event_ts TIMESTAMPTZ NOT NULL DEFAULT now())
 * </pre>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class JobLifecycleRecord {

    private Long id;
    private String jobId;
    private String action;
    private String actor;
    private String outcome;
    private String detail;
    private OffsetDateTime eventTs;
}
