package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;

/**
 * One row in the unified activity feed returned by
 * {@code GET /api/v1/events}. It is the cross-table projection the
 * pipeline-status-ui polls to drive completion push-notifications and the
 * in-app toast feed.
 *
 * <p>The feed coalesces six audit sources into a single newest-first stream:
 * <ul>
 *   <li>{@code audit.audit_event} — generic events (commits, maintenance, errors)</li>
 *   <li>{@code audit.batch_history} ({@code status = COMPLETED|OK} commits and
 *       {@code status = FAILED} failures) — batch outcomes</li>
 *   <li>{@code audit.dlq_events} — dead-letter / validation rejects</li>
 *   <li>{@code audit.schema_evolution} — detected DDL drift</li>
 *   <li>{@code audit.job_lifecycle} — operator start/stop/restart actions</li>
 *   <li>{@code audit.replay_log} — pointer replay actions issued from the UI</li>
 * </ul>
 *
 * @param id        stable, source-derived identifier (used by the UI to de-dupe
 *                  across polls; never reused for two distinct events)
 * @param ts        event timestamp (UTC instant)
 * @param type      logical UI event type — one of
 *                  {@code bronze_commit | silver_commit | gold_commit |
 *                  maintenance | schema_evolution | dlq | replay |
 *                  job_lifecycle | error}
 * @param severity  INFO | WARN | ERROR | FATAL
 * @param category  notification bucket the bell badge groups by — one of
 *                  {@code error | success | warning | info}; derived server-side
 *                  from {@code severity} + {@code type}
 * @param node      best-effort node / service the event belongs to (used as the
 *                  native-notification coalescing tag); derived from
 *                  {@code service_name} / {@code table_name} / {@code dataset_id}
 * @param datasetId dataset id when known
 * @param table     fully-qualified table when known (e.g. {@code silver.practitioner})
 * @param title     short human headline (notification title)
 * @param detail    one-line human detail (notification body)
 * @param dedupeKey stable read-state key the UI keys "seen/unseen" on; defaults to
 *                  {@code id} for every current source
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record EventDto(
        String id,
        Instant ts,
        String type,
        String severity,
        String category,
        String node,
        String datasetId,
        String table,
        String title,
        String detail,
        String dedupeKey
) {}
