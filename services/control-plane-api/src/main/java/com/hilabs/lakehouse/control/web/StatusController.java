package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.BatchSummary;
import com.hilabs.lakehouse.control.model.ErrorEntry;
import com.hilabs.lakehouse.control.model.NodeStatus;
import com.hilabs.lakehouse.control.service.MetricsService;
import com.hilabs.lakehouse.control.service.StatusService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.format.DateTimeParseException;

@RestController
@RequestMapping("/api/v1/pipeline")
@RequiredArgsConstructor
public class StatusController {

    private final StatusService statusService;
    private final MetricsService metricsService;

    /** Per-node live overlay aligned with the topology — the UI hits this on every poll. */
    @GetMapping("/status")
    public Flux<NodeStatus> status() {
        return statusService.allNodeStatuses();
    }

    @GetMapping("/nodes/{nodeId}")
    public Mono<NodeStatus> nodeStatus(@PathVariable String nodeId) {
        return statusService.nodeStatus(nodeId);
    }

    @GetMapping("/nodes/{nodeId}/batches")
    public Flux<BatchSummary> batches(@PathVariable String nodeId,
                                      @RequestParam(defaultValue = "20") int limit) {
        return Flux.fromIterable(metricsService.recentBatches(nodeId, limit));
    }

    @GetMapping("/nodes/{nodeId}/errors")
    public Flux<ErrorEntry> errors(@PathVariable String nodeId,
                                   @RequestParam(required = false) String since) {
        Instant from = null;
        if (since != null && !since.isBlank()) {
            try { from = Instant.parse(since); }
            catch (DateTimeParseException e) {
                throw new com.hilabs.lakehouse.control.exception.BadRequestException(
                        "Invalid 'since' (ISO-8601 expected): " + since);
            }
        }
        return Flux.fromIterable(metricsService.recentErrors(nodeId, from));
    }
}
