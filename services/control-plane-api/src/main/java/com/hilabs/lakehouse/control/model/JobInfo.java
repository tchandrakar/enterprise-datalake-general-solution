package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record JobInfo(
        String id,
        String name,
        /** SERVICE | SPARK_STREAMING | SPARK_BATCH */
        String kind,
        String mainClass,
        String description,
        /** UNKNOWN | NOT_RUNNING | SUBMITTED | RUNNING | FINISHED | FAILED | KILLED | PAUSED */
        String state,
        String submissionId,
        String applicationId,
        Instant submittedAt,
        Instant startedAt,
        Instant finishedAt,
        String sparkMasterUrl,
        String driverHost,
        String lastError,
        Map<String, Object> extra
) {}
