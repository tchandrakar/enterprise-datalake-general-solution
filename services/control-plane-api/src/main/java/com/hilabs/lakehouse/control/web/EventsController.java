package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.EventDto;
import com.hilabs.lakehouse.control.model.EventSummaryDto;
import com.hilabs.lakehouse.control.service.EventsService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.List;

/**
 * Unified activity feed the pipeline-status-ui polls (every ~2s) to drive
 * completion push-notifications and the in-app toast feed.
 *
 * <pre>
 * GET /api/v1/events?since=&lt;iso&gt;&amp;types=&lt;csv&gt;
 * </pre>
 *
 * <p>Returns ordered (newest-first) recent events derived from
 * {@code audit.audit_event} + {@code audit.batch_history} (status=COMPLETED) +
 * {@code audit.dlq_events} + {@code audit.schema_evolution} +
 * {@code audit.job_lifecycle}, each as an {@link EventDto}.
 *
 * <p>{@code since} is an inclusive ISO-8601 instant lower bound (the UI passes its
 * last-seen timestamp); when omitted the service defaults to the last hour.
 * {@code types} is an optional CSV of logical UI types
 * ({@code bronze_commit,silver_commit,gold_commit,maintenance,schema_evolution,
 * dlq,replay,job_lifecycle,error}); when omitted all types are returned.
 *
 * <p>The JDBC reads behind this are blocking, so the work is dispatched onto the
 * bounded-elastic scheduler to keep the Netty event loop free — matching the
 * pattern used by {@link SnapshotsController} and {@link StatusService}.
 */
@RestController
@RequestMapping("/api/v1/events")
@RequiredArgsConstructor
public class EventsController {

    private final EventsService events;

    @GetMapping
    public Flux<EventDto> events(@RequestParam(required = false) String since,
                                 @RequestParam(required = false) String types,
                                 @RequestParam(defaultValue = "200") int limit) {
        Instant from = parseSince(since);
        List<String> typeList = parseTypes(types);
        return Mono.fromCallable(() -> events.recentEvents(from, typeList, limit))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable);
    }

    /**
     * Thin roll-up of the same feed for the bell badge (polled every ~2s):
     *
     * <pre>
     * GET /api/v1/events/summary?since=&lt;iso&gt;&amp;types=&lt;csv&gt;
     * </pre>
     *
     * <p>Returns {@code { since, total, counts:{error,success,warning,info}, latestTs }}
     * over the same window/type filter as {@link #events}. All four count keys are
     * always present (0 default); {@code latestTs} is null when the window is empty.
     */
    @GetMapping("/summary")
    public Mono<EventSummaryDto> summary(@RequestParam(required = false) String since,
                                         @RequestParam(required = false) String types) {
        Instant from = parseSince(since);
        List<String> typeList = parseTypes(types);
        return Mono.fromCallable(() -> events.summarize(from, typeList))
                .subscribeOn(Schedulers.boundedElastic());
    }

    private static Instant parseSince(String since) {
        if (since == null || since.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(since);
        } catch (DateTimeParseException e) {
            throw new BadRequestException("Invalid 'since' (ISO-8601 expected): " + since);
        }
    }

    private static List<String> parseTypes(String types) {
        if (types == null || types.isBlank()) {
            return null;
        }
        return Arrays.stream(types.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }
}
