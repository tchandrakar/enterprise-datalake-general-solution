package com.hilabs.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;

/**
 * Row of {@code audit.audit_event}.
 *
 * <p>The generic "something happened" event. {@link #payload} is persisted as JSONB.
 * {@code eventId} / {@code eventTs} / {@code createdAt} are filled in by
 * {@link AuditService} (or the DB default) when null.
 *
 * <pre>
 * audit.audit_event(
 *   event_id UUID PRIMARY KEY,
 *   event_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
 *   service_name TEXT NOT NULL,
 *   event_type TEXT NOT NULL,
 *   severity TEXT NOT NULL DEFAULT 'INFO',
 *   dataset_id TEXT,
 *   table_name TEXT,
 *   payload JSONB,
 *   created_at TIMESTAMPTZ NOT NULL DEFAULT now())
 * </pre>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AuditEvent {

    private UUID eventId;
    private OffsetDateTime eventTs;
    private String serviceName;
    private String eventType;
    /** INFO | WARN | ERROR | FATAL — free text, defaults to INFO. */
    private String severity;
    private String datasetId;
    private String tableName;
    /** Serialized to JSONB. */
    private Map<String, Object> payload;
    private OffsetDateTime createdAt;
}
