package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.exception.UpstreamException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Talks to the Spark Standalone master:
 * <ul>
 *   <li>REST submit API ({@code /v1/submissions/create|status|kill}) on the
 *       6066 port — used to start/stop streaming apps.</li>
 *   <li>Master Web UI ({@code /json/}, {@code /api/v1/applications}) on 8080 —
 *       used to list running applications and read their app id / driver host.</li>
 * </ul>
 *
 * <p>The REST submit format is undocumented but stable enough across Spark 3.x.
 * We build the JSON envelope by hand.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SparkMasterClient {

    private final WebClient sparkMasterWebClient;
    @Qualifier("sparkMasterUiWebClient") private final WebClient sparkMasterUiWebClient;
    private final ObjectMapper mapper;

    public Mono<JsonNode> listAppsViaUi() {
        return sparkMasterUiWebClient.get()
                .uri("/json/")
                .accept(MediaType.APPLICATION_JSON)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .doOnError(e -> log.debug("Spark master /json/ failed: {}", e.toString()))
                .onErrorResume(e -> Mono.empty());
    }

    public Mono<JsonNode> getSubmissionStatus(String submissionId) {
        return sparkMasterWebClient.get()
                .uri("/v1/submissions/status/{id}", submissionId)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .onErrorResume(WebClientResponseException.class, e -> {
                    log.debug("status submission {} -> {}", submissionId, e.getStatusCode());
                    return Mono.just(mapper.createObjectNode()
                            .put("action", "SubmissionStatusResponse")
                            .put("success", false)
                            .put("message", e.getStatusCode() + " " + e.getResponseBodyAsString()));
                });
    }

    public Mono<JsonNode> killSubmission(String submissionId) {
        return sparkMasterWebClient.post()
                .uri("/v1/submissions/kill/{id}", submissionId)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .onErrorMap(WebClientResponseException.class,
                        e -> new UpstreamException("spark-master",
                                "kill failed: " + e.getStatusCode() + " " + e.getResponseBodyAsString(), e));
        }

    /**
     * Build the REST-submit JSON. {@code appResource} is typically an
     * {@code s3a://} or {@code file://} URL to a fat jar.
     */
    public Mono<JsonNode> createSubmission(SubmitRequest req) {
        Map<String, Object> body = buildSubmitEnvelope(req);
        return sparkMasterWebClient.post()
                .uri("/v1/submissions/create")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .onErrorMap(WebClientResponseException.class,
                        e -> new UpstreamException("spark-master",
                                "submit failed: " + e.getStatusCode() + " " + e.getResponseBodyAsString(), e));
    }

    Map<String, Object> buildSubmitEnvelope(SubmitRequest req) {
        Map<String, Object> sparkProperties = new LinkedHashMap<>();
        sparkProperties.put("spark.master", req.masterUrl());
        sparkProperties.put("spark.app.name", req.appName());
        sparkProperties.put("spark.submit.deployMode", "cluster");
        sparkProperties.put("spark.driver.supervise", "true");
        if (req.eventLogDir() != null) {
            sparkProperties.put("spark.eventLog.enabled", "true");
            sparkProperties.put("spark.eventLog.dir", req.eventLogDir());
        }
        if (req.extraSparkProps() != null) sparkProperties.putAll(req.extraSparkProps());

        Map<String, Object> envVars = new LinkedHashMap<>();
        if (req.envVars() != null) envVars.putAll(req.envVars());

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("action", "CreateSubmissionRequest");
        body.put("appResource", req.appResource());
        body.put("clientSparkVersion", req.sparkVersion());
        body.put("mainClass", req.mainClass());
        body.put("appArgs", req.appArgs() == null ? List.of() : req.appArgs());
        body.put("environmentVariables", envVars);
        body.put("sparkProperties", sparkProperties);
        return body;
    }

    public record SubmitRequest(
            String appName,
            String appResource,
            String mainClass,
            List<String> appArgs,
            String masterUrl,
            String sparkVersion,
            String eventLogDir,
            Map<String, Object> extraSparkProps,
            Map<String, String> envVars
    ) {}

    /** Static so tests can call without bringing up Spring context. */
    public static Map<String, Object> buildSubmitEnvelopeFor(SubmitRequest req) {
        return new SparkMasterClient(null, null, new ObjectMapper()).buildSubmitEnvelope(req);
    }

    /** Used by JobService.refreshFromMaster to project the master /json/ payload. */
    public Map<String, Map<String, Object>> indexAppsByName(JsonNode root) {
        Map<String, Map<String, Object>> byName = new HashMap<>();
        if (root == null || !root.has("activeapps")) return byName;
        JsonNode arr = root.get("activeapps");
        if (!arr.isArray()) return byName;
        for (JsonNode n : arr) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", n.path("id").asText(null));
            m.put("name", n.path("name").asText(null));
            m.put("user", n.path("user").asText(null));
            m.put("memoryperslave", n.path("memoryperslave").asInt(0));
            m.put("submitdate", n.path("submitdate").asText(null));
            m.put("state", n.path("state").asText(null));
            m.put("duration", n.path("duration").asLong(0L));
            byName.put(n.path("name").asText("(no-name)"), m);
        }
        return byName;
    }
}
