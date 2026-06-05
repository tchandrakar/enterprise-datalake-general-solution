package com.hilabs.producer.web;

import com.hilabs.producer.service.EventPublisher;
import com.hilabs.producer.service.WatcherService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/**
 * Lightweight status surface that the control-plane-api polls via RTK Query.
 *
 * <p>This is in addition to Spring Boot Actuator's {@code /actuator/health}; the
 * UI's "Producer" tile needs richer info (watcher loop state, last-N events) that
 * a binary health probe can't express.
 */
@RestController
@RequestMapping(path = "/api/v1", produces = MediaType.APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
public class HealthController {

    private final WatcherService watcher;
    private final EventPublisher publisher;

    @GetMapping("/status")
    public Mono<Map<String, Object>> status() {
        List<EventPublisher.RecentSend> recent = publisher.recent();
        List<Map<String, Object>> recentJson = recent.stream()
                .map(r -> Map.<String, Object>of(
                        "event_id", r.message().getEventId(),
                        "dataset_id", r.message().getDatasetId(),
                        "dataset_version", r.message().getDatasetVersion(),
                        "s3_path", r.message().getS3Path(),
                        "topic", r.topic(),
                        "event_ts", String.valueOf(r.message().getEventTs()),
                        "ingest_mode", r.message().getIngestMode().wire(),
                        "success", r.success(),
                        "error", r.error() == null ? "" : r.error()))
                .toList();

        Map<String, Object> body = Map.of(
                "service", "producer-svc",
                "watcher", Map.of(
                        "status", watcher.getStatus().name(),
                        "root", String.valueOf(watcher.getRootPath()),
                        "processed_count", watcher.getProcessedCount(),
                        "failed_count", watcher.getFailedCount()),
                "recent_events", recentJson);
        return Mono.just(body);
    }
}
