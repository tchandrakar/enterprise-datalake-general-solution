package com.hilabs.audit;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * Row of {@code audit.schema_evolution} — a detected DDL change against a table.
 *
 * <pre>
 * audit.schema_evolution(
 *   id BIGSERIAL PRIMARY KEY,
 *   table_name TEXT NOT NULL,
 *   change_type TEXT NOT NULL,
 *   column_name TEXT,
 *   old_type TEXT,
 *   new_type TEXT,
 *   detail JSONB,
 *   detected_by TEXT,
 *   event_ts TIMESTAMPTZ NOT NULL DEFAULT now())
 * </pre>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SchemaEvolutionRecord {

    private Long id;
    private String tableName;
    /** ADD_COLUMN | DROP_COLUMN | TYPE_CHANGE | ... */
    private String changeType;
    private String columnName;
    private String oldType;
    private String newType;
    /** Serialized to JSONB. */
    private Map<String, Object> detail;
    private String detectedBy;
    private OffsetDateTime eventTs;
}
