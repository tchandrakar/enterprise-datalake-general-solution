package com.hilabs.producer.web;

import com.hilabs.audit.AuditService;
import com.hilabs.producer.model.IngestMode;
import com.hilabs.producer.model.PointerMessage;
import com.hilabs.producer.service.EventPublisher;
import com.hilabs.producer.service.PointerMessageBuilder;
import com.hilabs.producer.service.SchemaValidator;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Backfill / replay endpoint. The control plane uses this to re-emit a pointer envelope
 * for an object already present in S3 (e.g. operator wants to re-run bronze for a
 * specific snapshot without re-uploading the source file).
 *
 * <p>The body lets the caller override the ingest_mode (e.g. force a {@code delta} replay
 * of a snapshot file). dataset_version + format + primary_file_in_zip are inferred from
 * the filename in the supplied {@code s3_path}.
 */
@Slf4j
@RestController
@RequestMapping(path = "/api/v1/replay", produces = MediaType.APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
public class ReplayController {

    private static final String SERVICE_NAME = "producer-svc";

    private final PointerMessageBuilder builder;
    private final SchemaValidator validator;
    private final EventPublisher publisher;
    private final AuditService audit;

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<ReplayResponse>> replay(@RequestBody @Valid ReplayRequest req) {
        return Mono.fromCallable(() -> doReplay(req))
                .subscribeOn(Schedulers.boundedElastic());
    }

    private ResponseEntity<ReplayResponse> doReplay(ReplayRequest req) {
        String fileName = lastSegment(req.getS3Path());
        PointerMessageBuilder.MappingMatch baseMapping = builder.match(fileName)
                .orElseGet(() -> new PointerMessageBuilder.MappingMatch(
                        req.getDatasetId(),
                        req.getFormat() != null ? req.getFormat() : "csv",
                        IngestMode.FULL_SNAPSHOT,
                        req.getPrimaryFileInZip()));

        // Caller may override the dataset id explicitly — trust them; useful when the
        // filename was renamed before being put in S3.
        PointerMessageBuilder.MappingMatch mapping = new PointerMessageBuilder.MappingMatch(
                req.getDatasetId(),
                req.getFormat() != null ? req.getFormat() : baseMapping.format(),
                req.getIngestMode() != null ? req.getIngestMode() : baseMapping.ingestMode(),
                req.getPrimaryFileInZip() != null ? req.getPrimaryFileInZip() : baseMapping.primaryFileInZip());

        PointerMessage envelope = builder.build(
                fileName,
                mapping,
                req.getS3Path(),
                req.getChecksumMd5(),
                req.getRowCountHint(),
                req.getSchemaHintUri(),
                req.getIngestMode());

        validator.validateOrThrow(envelope);

        String ingestModeWire = envelope.getIngestMode().wire();
        try {
            publisher.publish(envelope).get();
            log.info("Replay published dataset={} event_id={} s3={}",
                    envelope.getDatasetId(), envelope.getEventId(), envelope.getS3Path());
            // EventPublisher already emits the POINTER_PUBLISHED audit_event; here we record the
            // replay-specific row so the control plane can attribute the re-emit to this endpoint.
            audit.logReplay(envelope.getDatasetId(), envelope.getS3Path(), ingestModeWire,
                    parseUuid(envelope.getEventId()), SERVICE_NAME, "PUBLISHED");
            return ResponseEntity.accepted().body(new ReplayResponse(
                    envelope.getEventId(),
                    envelope.getDatasetId(),
                    envelope.getS3Path(),
                    ingestModeWire,
                    "PUBLISHED"));
        } catch (Exception e) {
            log.error("Replay publish failed dataset={} event_id={}",
                    envelope.getDatasetId(), envelope.getEventId(), e);
            audit.logReplay(envelope.getDatasetId(), envelope.getS3Path(), ingestModeWire,
                    parseUuid(envelope.getEventId()), SERVICE_NAME, "ERROR: " + e.getMessage());
            return ResponseEntity.internalServerError().body(new ReplayResponse(
                    envelope.getEventId(),
                    envelope.getDatasetId(),
                    envelope.getS3Path(),
                    ingestModeWire,
                    "ERROR: " + e.getMessage()));
        }
    }

    private static String lastSegment(String s3Path) {
        int slash = s3Path.lastIndexOf('/');
        return slash >= 0 ? s3Path.substring(slash + 1) : s3Path;
    }

    private static java.util.UUID parseUuid(String s) {
        if (s == null || s.isBlank()) {
            return null;
        }
        try {
            return java.util.UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    @Data
    public static class ReplayRequest {

        @NotBlank
        private String datasetId;

        @NotBlank
        @Pattern(regexp = "^s3a?://[a-z0-9][a-z0-9\\.-]{1,61}[a-z0-9]/.+",
                message = "s3Path must be s3://... or s3a://...")
        private String s3Path;

        private IngestMode ingestMode;

        private String format;

        private String primaryFileInZip;

        private String schemaHintUri;

        private Long rowCountHint;

        /** Optional: caller-supplied md5. If null, default placeholder is rejected by schema. */
        @Pattern(regexp = "^[a-f0-9]{32}$", message = "checksumMd5 must be 32 lowercase hex chars")
        private String checksumMd5;
    }

    public record ReplayResponse(String eventId,
                                 String datasetId,
                                 String s3Path,
                                 String ingestMode,
                                 String status) {}
}
