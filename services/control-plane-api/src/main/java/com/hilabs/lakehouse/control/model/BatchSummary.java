package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record BatchSummary(
        String nodeId,
        String batchId,
        Instant startedAt,
        Instant finishedAt,
        Long inputRows,
        Long outputRows,
        Long durationMs,
        /** OK | FAILED | RUNNING */
        String state,
        String errorMessage
) {}
