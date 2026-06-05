package com.hilabs.producer.service;

import com.hilabs.audit.AuditService;
import com.hilabs.producer.config.ProducerProperties;
import com.hilabs.producer.model.PointerMessage;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Long-running drop-watcher. One {@link WatchService} registered on the configured
 * root directory; for each {@code ENTRY_CREATE} event:
 *
 * <ol>
 *   <li>Skip ignored patterns (.DS_Store, *.tmp, partial copies).</li>
 *   <li>Debounce: poll size until it has been stable for {@code quiet-period-ms}.
 *       Protects against {@code cp} / {@code scp} that emits CREATE before the file
 *       is fully flushed.</li>
 *   <li>Resolve filename -> dataset mapping; if no mapping, move to {@code _failed/}.</li>
 *   <li>Stream-compute MD5.</li>
 *   <li>Upload to S3 at {@code <dataset_id>/<yyyy>/<MM>/<filename>}.</li>
 *   <li>Build + schema-validate pointer envelope.</li>
 *   <li>Publish to Kafka (acks=all, idempotent) and wait for ack.</li>
 *   <li>Move source file to {@code _processed/<yyyy>/<MM>/<filename>}.</li>
 * </ol>
 *
 * <p>Anything failing in steps 3-7 moves the file to {@code _failed/} with the
 * original name + a {@code .error.txt} sidecar describing the failure.
 *
 * <p>Subdirectories of the root are NOT watched. The root must be flat.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class WatcherService {

    private static final String SERVICE_NAME = "producer-svc";

    private final ProducerProperties props;
    private final PointerMessageBuilder builder;
    private final SchemaValidator validator;
    private final ChecksumService checksum;
    private final S3Uploader uploader;
    private final EventPublisher publisher;
    private final AuditService audit;

    private final AtomicBoolean running = new AtomicBoolean(false);
    @Getter
    private volatile WatcherStatus status = WatcherStatus.STOPPED;
    @Getter
    private volatile Path rootPath;
    @Getter
    private volatile long processedCount = 0;
    @Getter
    private volatile long failedCount = 0;

    private WatchService watchService;
    private List<PathMatcher> ignored;

    public void run() {
        if (!running.compareAndSet(false, true)) {
            log.warn("WatcherService.run() called while already running");
            return;
        }
        try {
            init();
            loop();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.info("Drop-watcher interrupted, exiting cleanly");
        } catch (ClosedWatchServiceException cws) {
            log.info("WatchService closed, exiting");
        } catch (Throwable t) {
            log.error("Drop-watcher event loop failed", t);
            status = WatcherStatus.CRASHED;
        } finally {
            running.set(false);
            closeQuietly();
        }
    }

    private void init() throws IOException {
        this.rootPath = Path.of(props.getWatcher().getRoot()).toAbsolutePath().normalize();
        Files.createDirectories(rootPath);
        Files.createDirectories(processedRoot());
        Files.createDirectories(failedRoot());

        this.watchService = FileSystems.getDefault().newWatchService();
        rootPath.register(watchService, StandardWatchEventKinds.ENTRY_CREATE);

        this.ignored = new ArrayList<>(props.getWatcher().getIgnoredPatterns().size());
        for (String glob : props.getWatcher().getIgnoredPatterns()) {
            ignored.add(FileSystems.getDefault().getPathMatcher("glob:" + glob));
        }

        // Scan pre-existing files dropped before the service started.
        catchUp();

        status = WatcherStatus.RUNNING;
        log.info("Drop-watcher started root={} processedSubdir={} failedSubdir={} ignored={}",
                rootPath, props.getWatcher().getProcessedSubdir(),
                props.getWatcher().getFailedSubdir(), props.getWatcher().getIgnoredPatterns());
    }

    private void catchUp() throws IOException {
        try (var stream = Files.list(rootPath)) {
            stream.filter(Files::isRegularFile)
                    .filter(p -> !isIgnored(p))
                    .forEach(this::tryHandleQuiet);
        }
    }

    private void loop() throws InterruptedException {
        while (running.get()) {
            WatchKey key = watchService.take();
            try {
                for (WatchEvent<?> ev : key.pollEvents()) {
                    if (ev.kind() == StandardWatchEventKinds.OVERFLOW) {
                        log.warn("WatchService overflow — rescanning root");
                        try {
                            catchUp();
                        } catch (IOException ioe) {
                            log.error("Catch-up rescan failed", ioe);
                        }
                        continue;
                    }
                    @SuppressWarnings("unchecked")
                    WatchEvent<Path> e = (WatchEvent<Path>) ev;
                    Path relative = e.context();
                    Path absolute = rootPath.resolve(relative);
                    if (!Files.isRegularFile(absolute) || isIgnored(absolute)) {
                        continue;
                    }
                    tryHandleQuiet(absolute);
                }
            } finally {
                if (!key.reset()) {
                    log.warn("WatchKey reset returned false — directory inaccessible; stopping");
                    running.set(false);
                }
            }
        }
    }

    private void tryHandleQuiet(Path file) {
        try {
            handle(file);
        } catch (Throwable t) {
            log.error("Failed to handle landed file {}: {}", file, t.getMessage(), t);
            moveToFailed(file, t);
            failedCount++;
        }
    }

    void handle(Path file) throws Exception {
        if (!waitUntilQuiet(file)) {
            log.warn("File {} never became quiet within {}ms; moving to _failed", file,
                    props.getWatcher().getQuietPeriodMs() * 30L);
            moveToFailed(file, new IllegalStateException("file never quiesced"));
            failedCount++;
            return;
        }

        String name = file.getFileName().toString();
        PointerMessageBuilder.MappingMatch mapping;
        try {
            mapping = builder.matchOrThrow(name);
        } catch (NoSuchElementException nse) {
            log.warn("No dataset mapping for {} — moving to _failed", name);
            moveToFailed(file, nse);
            failedCount++;
            return;
        }

        String md5 = checksum.md5Hex(file);
        String key = builder.objectKey(name, mapping.datasetId());
        String s3Url = uploader.upload(file, key, contentTypeFor(mapping.format()));

        PointerMessage envelope = builder.build(name, mapping, s3Url, md5, null, null, null);
        validator.validateOrThrow(envelope);
        // EventPublisher emits the POINTER_PUBLISHED audit_event in its send callback.
        publisher.publish(envelope).get(2, TimeUnit.MINUTES);

        // Record the drop->ingest in replay_log so the control plane has a single,
        // queryable provenance row per payload pointer (watcher drops + manual replays alike).
        audit.logReplay(envelope.getDatasetId(), envelope.getS3Path(),
                envelope.getIngestMode().wire(), parseUuid(envelope.getEventId()),
                SERVICE_NAME, "INGESTED");

        moveToProcessed(file);
        processedCount++;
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

    /**
     * Returns true when the file size has been stable for at least quietPeriodMs.
     * Bails out after ~30 polls so we don't loop forever on a stuck file.
     */
    boolean waitUntilQuiet(Path file) throws InterruptedException {
        long quiet = props.getWatcher().getQuietPeriodMs();
        long poll = props.getWatcher().getPollIntervalMs();
        long lastSize = -1L;
        long stableSince = 0L;
        int attempts = 0;
        int maxAttempts = (int) Math.max(30L, quiet * 30L / Math.max(1, poll));

        while (attempts++ < maxAttempts && running.get()) {
            if (!Files.exists(file)) {
                return false;
            }
            long size;
            try {
                BasicFileAttributes attrs = Files.readAttributes(file, BasicFileAttributes.class);
                size = attrs.size();
            } catch (IOException ioe) {
                return false;
            }
            long now = System.currentTimeMillis();
            if (size == lastSize) {
                if (stableSince == 0L) {
                    stableSince = now;
                }
                if (now - stableSince >= quiet && size > 0L) {
                    return true;
                }
            } else {
                lastSize = size;
                stableSince = 0L;
            }
            Thread.sleep(poll);
        }
        return false;
    }

    private boolean isIgnored(Path file) {
        Path name = file.getFileName();
        for (PathMatcher m : ignored) {
            if (m.matches(name)) {
                return true;
            }
        }
        return false;
    }

    private void moveToProcessed(Path file) throws IOException {
        Path target = stampedSubdir(processedRoot()).resolve(file.getFileName());
        Files.createDirectories(target.getParent());
        Files.move(file, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        log.info("Moved {} -> {}", file, target);
    }

    private void moveToFailed(Path file, Throwable cause) {
        String name = file.getFileName().toString();
        try {
            Path target = stampedSubdir(failedRoot()).resolve(file.getFileName());
            Files.createDirectories(target.getParent());
            Files.move(file, target, StandardCopyOption.REPLACE_EXISTING);
            Path sidecar = target.resolveSibling(file.getFileName() + ".error.txt");
            Files.writeString(sidecar,
                    cause.getClass().getName() + ": " + String.valueOf(cause.getMessage()));
            log.warn("Quarantined {} -> {}", file, target);
        } catch (IOException ioe) {
            log.error("Failed to quarantine {}", file, ioe);
        }
        // Surface the quarantine in the audit errors feed regardless of whether the
        // physical move succeeded; the control-plane errors panel reads ERROR/FATAL,
        // but WARN keeps a record without alarming. Best-effort and off the hot path.
        audit.logEvent(SERVICE_NAME, "FILE_QUARANTINED", "WARN", null, null,
                java.util.Map.of(
                        "fileName", name,
                        "cause", cause.getClass().getName(),
                        "message", String.valueOf(cause.getMessage())));
    }

    private Path processedRoot() {
        return rootPath.resolve(props.getWatcher().getProcessedSubdir());
    }

    private Path failedRoot() {
        return rootPath.resolve(props.getWatcher().getFailedSubdir());
    }

    private Path stampedSubdir(Path root) {
        java.time.OffsetDateTime now = java.time.OffsetDateTime.now(java.time.ZoneOffset.UTC);
        return root.resolve(String.format("%04d", now.getYear()))
                .resolve(String.format("%02d", now.getMonthValue()));
    }

    private static String contentTypeFor(String format) {
        return switch (format) {
            case "csv" -> "text/csv";
            case "tsv", "psv" -> "text/plain";
            case "json", "ndjson" -> "application/json";
            case "parquet" -> "application/x-parquet";
            case "zip" -> "application/zip";
            default -> "application/octet-stream";
        };
    }

    public void requestShutdown() {
        running.set(false);
        status = WatcherStatus.STOPPED;
        closeQuietly();
    }

    private void closeQuietly() {
        if (watchService != null) {
            try {
                watchService.close();
            } catch (IOException ignored) {
                // best-effort
            }
        }
    }

    public enum WatcherStatus { STOPPED, RUNNING, CRASHED }
}
