package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ErrorEntry(
        String nodeId,
        Instant ts,
        /** ERROR | WARN | FATAL */
        String level,
        String message,
        String stackTrace
) {}
