package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.model.NodeStatus;
import com.hilabs.lakehouse.control.model.StreamingProgressEvent;
import com.hilabs.lakehouse.control.model.Topology;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Aggregates per-node live state by combining:
 * <ul>
 *   <li>{@link MetricsService} (Spark progress events) — for streaming nodes.</li>
 *   <li>{@link IcebergService} — for table nodes (latest snapshot + row count).</li>
 *   <li>{@link KafkaService} — for topic nodes (total messages).</li>
 *   <li>{@link JobService} — for spark/service nodes (RUNNING/PAUSED/etc.).</li>
 * </ul>
 *
 * The result is a list of {@link NodeStatus} aligned with the topology nodes,
 * which the UI overlays on the DAG.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class StatusService {

    private final TopologyService topology;
    private final MetricsService metrics;
    private final IcebergService iceberg;
    private final KafkaService kafka;
    private final JobService jobs;

    public Flux<NodeStatus> allNodeStatuses() {
        Map<String, Topology.TopologyNode> index = topology.nodeIndex();
        Map<String, StreamingProgressEvent> progressByNode = metrics.snapshot();

        return Flux.fromIterable(index.values())
                .flatMap(n -> Mono.fromCallable(() -> statusFor(n, progressByNode.get(n.id())))
                        .onErrorResume(e -> {
                            log.warn("status for {} failed: {}", n.id(), e.toString());
                            return Mono.just(NodeStatus.unknown(n.id()));
                        })
                        .subscribeOn(Schedulers.boundedElastic()), 8);
    }

    public Mono<NodeStatus> nodeStatus(String nodeId) {
        Topology.TopologyNode n = topology.requireNode(nodeId);
        StreamingProgressEvent ev = metrics.latest(nodeId);
        return Mono.fromCallable(() -> statusFor(n, ev))
                .subscribeOn(Schedulers.boundedElastic());
    }

    // ----------------- per-kind status -----------------

    private NodeStatus statusFor(Topology.TopologyNode n, StreamingProgressEvent ev) {
        return switch (Optional.ofNullable(n.kind()).orElse("")) {
            case "table" -> tableStatus(n);
            case "topic" -> topicStatus(n);
            case "spark_streaming", "spark_batch" -> streamingStatus(n, ev);
            case "service", "source", "query" -> serviceStatus(n);
            default -> NodeStatus.unknown(n.id());
        };
    }

    private NodeStatus tableStatus(Topology.TopologyNode n) {
        if (n.table() == null) return NodeStatus.unknown(n.id());
        try {
            var summary = iceberg.describeTable(n.table().namespace(), n.table().name());
            // The table EXISTS (describeTable succeeded). A null current snapshot
            // just means no data has been committed yet — that is EMPTY (neutral),
            // NOT DOWN (which alarms as a failure). DOWN/UNKNOWN are reserved for
            // the catch block below (table missing / catalog unreachable).
            String state = summary.currentSnapshotId() == null ? "EMPTY" : "OK";
            return new NodeStatus(
                    n.id(), state,
                    null, null,
                    summary.rowCount(),
                    summary.currentSnapshotId(),
                    summary.lastUpdated(),
                    null, null,
                    Map.of(
                            "format", summary.format(),
                            "fileCount", summary.fileCount() == null ? 0L : summary.fileCount(),
                            "totalSizeBytes", summary.totalSizeBytes() == null ? 0L : summary.totalSizeBytes()
                    ));
        } catch (Exception e) {
            return new NodeStatus(n.id(), "UNKNOWN", null, null, null, null, null, null, null,
                    Map.of("error", e.getMessage()));
        }
    }

    private NodeStatus topicStatus(Topology.TopologyNode n) {
        String name = n.label();
        try {
            var info = kafka.describeTopic(name);
            return new NodeStatus(
                    n.id(), "OK",
                    null, null,
                    info.totalMessages(),
                    null,
                    Instant.now(),
                    null, null,
                    Map.of(
                            "partitions", info.partitions(),
                            "earliestOffset", info.earliestOffset() == null ? 0L : info.earliestOffset(),
                            "latestOffset", info.latestOffset() == null ? 0L : info.latestOffset()
                    ));
        } catch (Exception e) {
            return new NodeStatus(n.id(), "DOWN", null, null, null, null, null, null, null,
                    Map.of("error", e.getMessage()));
        }
    }

    private NodeStatus streamingStatus(Topology.TopologyNode n, StreamingProgressEvent ev) {
        // First, get job lifecycle (RUNNING/PAUSED/etc.) from JobService.
        String jobId = n.jobId();
        String state = "UNKNOWN";
        if (jobId != null) {
            try {
                var info = jobs.getJob(jobId).block();
                if (info != null) state = info.state();
            } catch (Exception e) {
                log.debug("getJob {} failed: {}", jobId, e.toString());
            }
        }
        if (ev == null) {
            return new NodeStatus(n.id(),
                    state,
                    null, null, null, null, null, null, null,
                    Map.of("jobId", jobId == null ? "" : jobId));
        }
        return new NodeStatus(
                n.id(),
                ev.errorMessage() != null ? "DEGRADED" : (state.equals("RUNNING") || state.equals("UNKNOWN") ? "OK" : state),
                ev.processedRowsPerSecond() != null ? ev.processedRowsPerSecond() : ev.inputRowsPerSecond(),
                ev.lagSeconds(),
                ev.rowCount(),
                ev.lastSnapshotId(),
                ev.ts(),
                ev.batchId(),
                ev.errorMessage() == null ? 0L : 1L,
                detailsFor(ev, jobId));
    }

    private NodeStatus serviceStatus(Topology.TopologyNode n) {
        return new NodeStatus(n.id(), "OK", null, null, null, null,
                Instant.now(), null, null,
                Map.of("kind", n.kind()));
    }

    private static Map<String, Object> detailsFor(StreamingProgressEvent ev, String jobId) {
        Map<String, Object> m = new LinkedHashMap<>();
        if (jobId != null) m.put("jobId", jobId);
        if (ev.batchDurationMs() != null) m.put("batchDurationMs", ev.batchDurationMs());
        if (ev.numInputRows() != null) m.put("numInputRows", ev.numInputRows());
        return m;
    }
}
