package com.hilabs.producer.service;

import com.hilabs.producer.config.ProducerProperties;
import com.hilabs.producer.config.ProducerProperties.DatasetMapping;
import com.hilabs.producer.model.IngestMode;
import com.hilabs.producer.model.PointerMessage;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves a landed filename to a {@link MappingMatch} (dataset_id + default format +
 * default ingest_mode) and builds a fully-populated {@link PointerMessage}.
 *
 * <p>The mapping table is the {@code producer.dataset-mapping} list in application.yml.
 * First match wins, evaluated in order. Regex is case-insensitive against the bare
 * filename (not the full path).
 *
 * <p>{@code dataset_version} is inferred per dataset family:
 * <ul>
 *   <li>NPPES files carry a yyyymmdd-yyyymmdd range; we use the second date trimmed to
 *       {@code yyyy-MM}.</li>
 *   <li>Open Payments names embed {@code PGYR<year>_P<mmddyyyy>_<mmddyyyy>}; we keep the
 *       {@code PGYR<year>_P<mmddyyyy>} prefix as the publisher's version label.</li>
 *   <li>DAC has no version embedded — fall back to today's {@code yyyy-MM}.</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PointerMessageBuilder {

    private static final DateTimeFormatter YEAR_MONTH = DateTimeFormatter.ofPattern("yyyy-MM");
    private static final Pattern NPPES_RANGE = Pattern.compile("(\\d{8})-(\\d{8})");
    private static final Pattern OP_VERSION = Pattern.compile("PGYR(\\d{4})_P(\\d{8})");

    private final ProducerProperties props;
    private List<CompiledMapping> compiled;

    @PostConstruct
    void compile() {
        List<CompiledMapping> out = new ArrayList<>(props.getDatasetMapping().size());
        for (DatasetMapping m : props.getDatasetMapping()) {
            out.add(new CompiledMapping(
                    Pattern.compile(m.getPattern(), Pattern.CASE_INSENSITIVE),
                    m));
        }
        this.compiled = List.copyOf(out);
        log.info("Compiled {} dataset filename mappings", compiled.size());
    }

    public Optional<MappingMatch> match(String fileName) {
        for (CompiledMapping cm : compiled) {
            Matcher mat = cm.pattern.matcher(fileName);
            if (mat.matches()) {
                return Optional.of(new MappingMatch(
                        cm.mapping.getDatasetId(),
                        cm.mapping.getFormat(),
                        cm.mapping.getIngestMode(),
                        cm.mapping.getPrimaryFileInZip()));
            }
        }
        return Optional.empty();
    }

    public MappingMatch matchOrThrow(String fileName) {
        return match(fileName).orElseThrow(() -> new NoSuchElementException(
                "No dataset mapping matches filename: " + fileName));
    }

    /**
     * Build a fully-populated envelope (schema-version, UUID, ts, md5) for an uploaded
     * S3 object. Caller supplies the md5 and the final s3 path; the version is inferred
     * from the filename.
     */
    public PointerMessage build(String fileName,
                                MappingMatch mapping,
                                String s3Path,
                                String md5Hex,
                                Long rowCountHint,
                                String schemaHintUri,
                                IngestMode overrideIngestMode) {
        IngestMode mode = overrideIngestMode != null ? overrideIngestMode : mapping.ingestMode();
        return PointerMessage.builder()
                .schemaVersion(PointerMessage.CURRENT_SCHEMA_VERSION)
                .eventId(UUID.randomUUID().toString())
                .producerId(props.getProducerId())
                .datasetId(mapping.datasetId())
                .datasetVersion(inferVersion(fileName, mapping.datasetId()))
                .s3Path(s3Path)
                .format(mapping.format())
                .primaryFileInZip(mapping.primaryFileInZip())
                .schemaHintUri(schemaHintUri)
                .rowCountHint(rowCountHint)
                .checksumMd5(md5Hex)
                .eventTs(OffsetDateTime.now(ZoneOffset.UTC))
                .ingestMode(mode)
                .build();
    }

    /**
     * Convenience for the file watcher: extract {@link Path#getFileName()} and dispatch.
     */
    public PointerMessage build(Path file, String s3Path, String md5Hex) {
        String name = file.getFileName().toString();
        MappingMatch mapping = matchOrThrow(name);
        return build(name, mapping, s3Path, md5Hex, null, null, null);
    }

    String inferVersion(String fileName, String datasetId) {
        if (datasetId.startsWith("nppes_")) {
            Matcher m = NPPES_RANGE.matcher(fileName);
            if (m.find()) {
                String end = m.group(2); // yyyymmdd
                return end.substring(0, 4) + "-" + end.substring(4, 6);
            }
        }
        if (datasetId.equals("op_general_payments_yearly")) {
            Matcher m = OP_VERSION.matcher(fileName);
            if (m.find()) {
                return "PGYR" + m.group(1) + "_P" + m.group(2);
            }
        }
        // Fall-through: stamp with today's yyyy-MM so we still produce a valid version label.
        return OffsetDateTime.now(ZoneOffset.UTC).format(YEAR_MONTH);
    }

    /**
     * Build the canonical S3 object key for a landed file:
     * {@code <dataset_id>/<yyyy>/<MM>/<filename>} — bucket is supplied by the caller.
     */
    public String objectKey(String fileName, String datasetId) {
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        return String.format(Locale.ROOT, "%s/%04d/%02d/%s",
                datasetId, now.getYear(), now.getMonthValue(), fileName);
    }

    public record MappingMatch(String datasetId,
                               String format,
                               IngestMode ingestMode,
                               String primaryFileInZip) {}

    private record CompiledMapping(Pattern pattern, DatasetMapping mapping) {}
}
