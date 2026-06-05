package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.hilabs.audit.AuditService;
import com.hilabs.lakehouse.control.config.LandingProps;
import com.hilabs.lakehouse.control.config.ProducerProps;
import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.exception.UpstreamException;
import com.hilabs.lakehouse.control.model.PendingFile;
import com.hilabs.lakehouse.control.model.ReplayRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Ingestion replay + pending-file listing. The actual Kafka publish is done
 * by producer-svc; we forward the call and persist an audit row in
 * {@code replay_log}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionService {

    private static final String SERVICE_NAME = "control-plane-api";

    @Qualifier("producerSvcWebClient")
    private final WebClient producerWebClient;
    private final ProducerProps producerProps;
    private final LandingProps landingProps;
    private final AuditService audit;

    public Mono<JsonNode> replay(ReplayRequest req) {
        if (req == null || req.datasetId() == null || req.datasetId().isBlank()) {
            return Mono.error(new BadRequestException("datasetId is required"));
        }
        if ((req.eventId() == null || req.eventId().isBlank())
                && (req.s3Path() == null || req.s3Path().isBlank())) {
            return Mono.error(new BadRequestException("either eventId or s3Path is required"));
        }
        return producerWebClient.post()
                .uri(producerProps.getReplayPath())
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(req)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .doOnNext(node -> recordReplay(req, node))
                .onErrorMap(WebClientResponseException.class,
                        e -> new UpstreamException("producer-svc",
                                "replay failed: " + e.getStatusCode() + " " + e.getResponseBodyAsString(), e));
    }

    public Mono<JsonNode> retryBatch(List<String> eventIds, String reason, String requestedBy) {
        if (eventIds == null || eventIds.isEmpty()) {
            return Mono.error(new BadRequestException("eventIds is required"));
        }
        return producerWebClient.post()
                .uri(producerProps.getReplayPath() + "/batch")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(java.util.Map.of(
                        "eventIds", eventIds,
                        "reason", reason == null ? "" : reason,
                        "requestedBy", requestedBy == null ? "control-plane-api" : requestedBy))
                .retrieve()
                .bodyToMono(JsonNode.class)
                .onErrorMap(WebClientResponseException.class,
                        e -> new UpstreamException("producer-svc",
                                "retry-batch failed: " + e.getStatusCode() + " " + e.getResponseBodyAsString(), e));
    }

    /**
     * Lists pending drops by:
     * <ol>
     *   <li>Asking producer-svc {@code GET /api/v1/pending}; if that returns
     *       data, return it. Producer-svc is the source of truth.</li>
     *   <li>Falling back to a filesystem scan of {@code landing.incoming-dir}
     *       (works in dev where producer-svc isn't running).</li>
     * </ol>
     */
    public Flux<PendingFile> pending() {
        return producerWebClient.get()
                .uri(producerProps.getPendingPath())
                .accept(MediaType.APPLICATION_JSON)
                .retrieve()
                .bodyToFlux(PendingFile.class)
                .onErrorResume(e -> {
                    log.debug("producer-svc /pending unavailable ({}); falling back to FS scan", e.toString());
                    return Flux.defer(this::scanLanding).subscribeOn(Schedulers.boundedElastic());
                });
    }

    private Flux<PendingFile> scanLanding() {
        Path root = Paths.get(landingProps.getIncomingDir());
        if (!Files.isDirectory(root)) {
            log.debug("landing incoming dir does not exist: {}", root);
            return Flux.empty();
        }
        List<PendingFile> out = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(root)) {
            for (Path p : stream) {
                if (Files.isRegularFile(p)) {
                    out.add(new PendingFile(
                            p.toAbsolutePath().toString(),
                            p.getFileName().toString(),
                            Files.size(p),
                            Files.getLastModifiedTime(p).toInstant(),
                            "PENDING",
                            inferDatasetId(p.getFileName().toString()),
                            null));
                }
            }
        } catch (IOException e) {
            return Flux.error(new UpstreamException("landing", "scan failed: " + e.getMessage(), e));
        }
        return Flux.fromIterable(out);
    }

    private static String inferDatasetId(String filename) {
        String low = filename.toLowerCase();
        if (low.startsWith("npidata_pfile")) return "nppes_npi_monthly";
        if (low.startsWith("othername_pfile")) return "nppes_othername";
        if (low.startsWith("pl_pfile")) return "nppes_pracloc";
        if (low.startsWith("endpoint_pfile")) return "nppes_endpoint";
        if (low.startsWith("nppes_deactivated")) return "nppes_deactivation";
        if (low.startsWith("dac_") || low.contains("downloadablefile")) return "dac_national";
        if (low.startsWith("op_dtl_gnrl")) return "op_general_payments_yearly";
        return null;
    }

    /**
     * Persist the replay attempt to the unified {@code audit.replay_log} via AuditService.
     * The producer-svc side also writes its own replay row at publish time; this row records
     * the control-plane-initiated request (s3 path, ingest mode, the resulting event id, and
     * the reason carried in the {@code outcome}). Best-effort + async.
     */
    private void recordReplay(ReplayRequest req, JsonNode response) {
        String newEventId = response == null ? null : response.path("eventId").asText(null);
        UUID eventId = parseUuid(newEventId != null ? newEventId : req.eventId());
        String s3Path = req.s3Path() != null ? req.s3Path()
                : (response == null ? null : response.path("s3Path").asText(null));
        String status = response == null ? "REQUESTED" : response.path("status").asText("REQUESTED");
        String actor = req.requestedBy() == null ? SERVICE_NAME : req.requestedBy();
        String outcome = req.reason() == null || req.reason().isBlank()
                ? status : status + " (" + req.reason() + ")";

        audit.logReplay(req.datasetId(), s3Path, req.ingestMode(), eventId, actor, outcome);
    }

    private static UUID parseUuid(String s) {
        if (s == null || s.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** Test seam: filename -> dataset id. */
    public static String __inferDatasetIdForTest(String filename) { return inferDatasetId(filename); }
}
