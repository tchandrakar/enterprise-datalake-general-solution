package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record SchemaHistoryEntry(
        Integer schemaId,
        Boolean current,
        List<TableSummary.ColumnInfo> columns,
        List<String> identifierFields
) {}
