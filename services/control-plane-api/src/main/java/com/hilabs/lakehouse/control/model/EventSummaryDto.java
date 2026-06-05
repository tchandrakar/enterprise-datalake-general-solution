package com.hilabs.lakehouse.control.model;

import java.time.Instant;
import java.util.Map;

/**
 * Thin roll-up of the activity feed returned by {@code GET /api/v1/events/summary}.
 * It is what the pipeline-status-ui bell badge polls (every ~2s) so it can render an
 * unread count without pulling the full {@link EventDto} list on every tick.
 *
 * <p>It is computed over the exact same window/type filter as
 * {@code GET /api/v1/events}: the events are bucketed by {@link EventDto#category()}
 * into the four notification buckets and counted.
 *
 * @param since    the effective lower bound the summary was computed for, echoed
 *                 back as an ISO-8601 instant string (null ⇒ service default window)
 * @param total    total number of events in the window after the type filter
 * @param counts   per-category counts; always carries all four keys
 *                 {@code error, success, warning, info} (0 when absent)
 * @param latestTs timestamp of the newest event in the window, or null when empty
 */
public record EventSummaryDto(
        String since,
        long total,
        Map<String, Long> counts,
        Instant latestTs
) {}
