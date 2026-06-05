package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

/**
 * Common error envelope returned by {@code GlobalExceptionHandler}.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(
        Instant ts,
        int status,
        String error,
        String code,
        String message,
        String path,
        Map<String, Object> details
) {}
