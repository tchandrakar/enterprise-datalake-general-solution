package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record SnapshotEntry(
        Long snapshotId,
        Long parentSnapshotId,
        Instant committedAt,
        String operation,
        Long addedRecords,
        Long deletedRecords,
        Long totalRecords,
        Long addedFiles,
        Long deletedFiles,
        Long totalFiles,
        Map<String, String> summary
) {}
