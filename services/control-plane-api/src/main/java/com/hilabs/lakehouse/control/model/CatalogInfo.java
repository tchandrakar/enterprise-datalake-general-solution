package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record CatalogInfo(
        String name,
        String type,                // jdbc
        String warehouse,
        List<String> namespaces,
        Integer tableCount,
        String icebergVersion,
        String jdbcUrl              // catalog DB URL, password redacted
) {}
