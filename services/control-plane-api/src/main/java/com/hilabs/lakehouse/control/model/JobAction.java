package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.constraints.NotBlank;

import java.time.Instant;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record JobAction(
        @NotBlank String action,           // start | stop | pause | restart | checkpoint-reset
        String reason,
        String submittedBy,
        Map<String, Object> args,
        /** Filled in by the response. */
        String resultStatus,
        String submissionId,
        Instant ts,
        String message
) {
    public JobAction withResult(String resultStatus, String submissionId, String message) {
        return new JobAction(action, reason, submittedBy, args,
                resultStatus, submissionId, Instant.now(), message);
    }
}
