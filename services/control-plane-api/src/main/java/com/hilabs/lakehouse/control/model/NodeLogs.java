package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

/**
 * Tail of a node's process logs, returned by
 * {@code GET /api/v1/pipeline/nodes/{id}/logs?tail=N}.
 *
 * <p>For spark/streaming nodes {@code source} is the resolved docker
 * {@code container_name} and {@code lines} is the last {@code tail} lines of
 * {@code docker logs}. When the container (or the docker CLI) is unavailable the
 * endpoint still returns 200 with empty {@code lines} and an explanatory
 * {@code note} — never a 5xx — so the Logs tab degrades gracefully.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record NodeLogs(
        String nodeId,
        /** Where the lines came from — typically the docker container name. */
        String source,
        /** Oldest → newest log lines (already trimmed of trailing newlines). */
        List<String> lines,
        /** Present only when logs could not be read (e.g. container not running). */
        String note
) {

    /** A successful tail from a named source. */
    public static NodeLogs of(String nodeId, String source, List<String> lines) {
        return new NodeLogs(nodeId, source, lines == null ? List.of() : lines, null);
    }

    /** A graceful "no logs" result carrying an explanatory note. */
    public static NodeLogs unavailable(String nodeId, String source, String note) {
        return new NodeLogs(nodeId, source, List.of(), note);
    }
}
