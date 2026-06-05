package com.hilabs.lakehouse.control.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.hilabs.lakehouse.control.model.PendingFile;
import com.hilabs.lakehouse.control.model.ReplayRequest;
import com.hilabs.lakehouse.control.service.IngestionService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/ingest")
@RequiredArgsConstructor
public class IngestionController {

    private final IngestionService ingestion;

    @PostMapping("/replay")
    public Mono<JsonNode> replay(@Valid @RequestBody ReplayRequest req) {
        return ingestion.replay(req);
    }

    @GetMapping("/pending")
    public Flux<PendingFile> pending() {
        return ingestion.pending();
    }

    @PostMapping("/retry-batch")
    public Mono<JsonNode> retryBatch(@RequestBody Map<String, Object> body) {
        @SuppressWarnings("unchecked")
        List<String> eventIds = (List<String>) body.getOrDefault("eventIds", List.of());
        String reason = (String) body.getOrDefault("reason", null);
        String requestedBy = (String) body.getOrDefault("requestedBy", null);
        return ingestion.retryBatch(eventIds, reason, requestedBy);
    }
}
