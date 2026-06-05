package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record Settings(
        String app,
        String version,
        String profile,
        Integer pollIntervalMs,
        Integer queryMaxRows,
        List<String> kafkaTopics,
        List<String> namespaces,
        Map<String, String> services
) {}
