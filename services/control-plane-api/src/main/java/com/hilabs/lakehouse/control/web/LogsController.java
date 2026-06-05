package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.NodeLogs;
import com.hilabs.lakehouse.control.service.ContainerLogService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Live job-log tail for a pipeline node. The UI's per-node "Logs" tab polls this
 * (~3s) while open. The docker-logs read is blocking, so it runs on the
 * bounded-elastic scheduler — same pattern as {@link KafkaController}.
 *
 * <pre>
 *   GET /api/v1/pipeline/nodes/{id}/logs?tail=200
 *     → { nodeId, source, lines: [...] }                  (spark node, container up)
 *     → { nodeId, source, lines: [], note: "logs unavailable (…)" }  (container down)
 * </pre>
 */
@RestController
@RequestMapping("/api/v1/pipeline")
@RequiredArgsConstructor
public class LogsController {

    private final ContainerLogService logs;

    @GetMapping("/nodes/{nodeId}/logs")
    public Mono<NodeLogs> nodeLogs(@PathVariable String nodeId,
                                   @RequestParam(defaultValue = "200") int tail) {
        return Mono.fromCallable(() -> logs.tail(nodeId, tail))
                .subscribeOn(Schedulers.boundedElastic());
    }
}
