package com.hilabs.lakehouse.control.web.internal;

import com.hilabs.lakehouse.control.model.StreamingProgressEvent;
import com.hilabs.lakehouse.control.service.MetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/**
 * Internal-only endpoint: the Spark Structured Streaming apps register a
 * {@code StreamingQueryListener} that POSTs a {@link StreamingProgressEvent}
 * here after every micro-batch (and on errors). The UI never calls this —
 * it polls {@code /api/v1/pipeline/status} and {@code /api/v1/metrics/series}
 * which read off the in-memory ring buffer this endpoint feeds.
 *
 * <p>Lives under {@code /internal/} on purpose — the same nginx that fronts
 * the UI can block this path, while in-cluster Spark drivers reach it
 * over the docker network.
 */
@Slf4j
@RestController
@RequestMapping("/internal/metrics")
@RequiredArgsConstructor
public class MetricsIngestController {

    private final MetricsService metrics;

    @PostMapping("/progress")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public Mono<Void> ingest(@RequestBody StreamingProgressEvent event) {
        metrics.ingest(event);
        return Mono.empty();
    }

    @PostMapping("/progress/batch")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public Mono<Void> ingestBatch(@RequestBody List<StreamingProgressEvent> events) {
        if (events == null) return Mono.empty();
        for (StreamingProgressEvent ev : events) metrics.ingest(ev);
        return Mono.empty();
    }

    /** Trivial liveness check (kept here so the spark drivers can sanity-check the URL). */
    @PostMapping("/heartbeat")
    public Mono<Map<String, Object>> heartbeat() {
        return Mono.just(Map.of("ok", true));
    }
}
