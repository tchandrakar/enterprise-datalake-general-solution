package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkaMessage(
        String topic,
        int partition,
        long offset,
        Instant timestamp,
        String key,
        Object value,
        Map<String, String> headers
) {}
