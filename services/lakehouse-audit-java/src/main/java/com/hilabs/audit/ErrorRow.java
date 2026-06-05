package com.hilabs.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * Read-side projection returned by {@link AuditService#recentErrors(OffsetDateTime)}.
 * It is a flattened view of an {@code audit.audit_event} row whose severity is
 * {@code ERROR}/{@code FATAL} (plus failed {@code batch_history} rows, surfaced via
 * {@code event_type = BATCH_FAILED}).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ErrorRow {

    private OffsetDateTime eventTs;
    private String serviceName;
    private String eventType;
    private String severity;
    private String datasetId;
    private String tableName;
    private Map<String, Object> payload;
}
