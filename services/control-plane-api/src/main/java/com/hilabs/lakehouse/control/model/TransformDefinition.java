package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

/**
 * No-code silver/gold transform spec, authored from the UI's "Transform Builder"
 * and persisted via {@code POST/PUT /api/v1/transform-definitions}. The Spark
 * "config-transformer" engine reads the enabled set from
 * {@code GET /internal/transform-definitions} and compiles each definition into a
 * SELECT … FROM … (JOIN …) … GROUP BY … plan, then MERGEs into {@code targetTable}.
 *
 * <p>The whole record is stored authoritatively as a single JSONB document in the
 * {@code transform_definition.definition} column; {@code id}/{@code layer}/
 * {@code targetTable}/{@code enabled} are denormalized into their own columns for
 * cheap filtering. camelCase is the wire contract shared with the engine and UI.
 *
 * <p>A transform is layer-scoped:
 * <ul>
 *   <li>{@code layer=silver} reads only {@code bronze.*} sources and writes {@code silver.*}.</li>
 *   <li>{@code layer=gold} reads only {@code silver.*} sources and writes {@code gold.*}.</li>
 * </ul>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public record TransformDefinition(
        String id,
        /** 'silver' | 'gold' */
        String layer,
        /** {@code namespace.table} (no catalog), namespace must equal {@code layer}. */
        String targetTable,
        List<Source> sources,
        /** Grouping grain (qualified column refs, e.g. {@code p.npi}); null/empty ⇒ no GROUP BY. */
        List<String> grain,
        List<Column> columns,
        /** Subset of {@link Column#name()} used as MERGE match keys. */
        List<String> mergeKeys,
        /** {@code merge} | {@code append} (defaults to {@code merge} when null). */
        String writeMode,
        /** Optional row filter (SQL boolean expression); null ⇒ no WHERE. */
        String filter,
        Boolean enabled,
        /** Set on reads; epoch-millis of the last upsert (null when never saved). */
        Long updatedAt
) {

    /** A FROM/JOIN source table. {@code primary=true} marks the driving table (the FROM). */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Source(
            /** {@code namespace.table} (no catalog), e.g. {@code silver.fhir_practitioner}. */
            String table,
            String alias,
            Boolean primary,
            /** {@code inner} | {@code left} | {@code right} | {@code full} (ignored on the primary). */
            String joinType,
            /** ON clause for non-primary sources, e.g. {@code p.npi = pay.npi}. */
            String joinExpr
    ) {}

    /**
     * An output column. {@code expr} is the source projection; {@code agg} is null
     * for plain projections, otherwise one of
     * {@code sum|min|max|avg|count|first|last|collect_set|collect_list}.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Column(
            String name,
            /** Iceberg/Spark type, e.g. {@code string}, {@code decimal(18,2)}. */
            String type,
            Boolean nullable,
            String expr,
            String agg
    ) {}

    /** Same definition carrying a fresh {@code updatedAt} stamp (used on read-back). */
    public TransformDefinition withUpdatedAt(Long ts) {
        return new TransformDefinition(
                id, layer, targetTable, sources, grain, columns, mergeKeys,
                writeMode, filter, enabled, ts);
    }

    /** Same definition with {@code id} forced to {@code newId} (used on PUT by path). */
    public TransformDefinition withId(String newId) {
        return new TransformDefinition(
                newId, layer, targetTable, sources, grain, columns, mergeKeys,
                writeMode, filter, enabled, updatedAt);
    }
}
