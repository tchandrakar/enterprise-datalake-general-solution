package com.hilabs.lakehouse.control.service;

import com.hilabs.audit.AuditService;
import com.hilabs.audit.BatchRecord;
import com.hilabs.audit.ErrorRow;
import com.hilabs.lakehouse.control.config.MetricsProps;
import com.hilabs.lakehouse.control.model.BatchSummary;
import com.hilabs.lakehouse.control.model.ErrorEntry;
import com.hilabs.lakehouse.control.model.MetricsSeries;
import com.hilabs.lakehouse.control.model.StreamingProgressEvent;
import com.hilabs.lakehouse.control.model.Topology;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory ring buffer fed from {@code POST /internal/metrics/progress}.
 * Streaming apps post a Spark {@code StreamingQueryProgress} snippet on each
 * micro-batch; this service rolls it into per-node series and per-node batch
 * summaries that the UI can poll.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MetricsService {

    private static final String SERVICE_NAME = "control-plane-api";

    private final MetricsProps props;
    private final AuditService audit;
    private final TopologyService topology;

    /** nodeId -> ring buffer of progress events (newest at tail). */
    private final ConcurrentHashMap<String, Deque<StreamingProgressEvent>> ring = new ConcurrentHashMap<>();
    /** nodeId -> ring buffer of error entries. */
    private final ConcurrentHashMap<String, Deque<ErrorEntry>> errors = new ConcurrentHashMap<>();

    public void ingest(StreamingProgressEvent ev) {
        if (ev == null || ev.nodeId() == null) {
            log.warn("Dropping progress event without nodeId");
            return;
        }
        Deque<StreamingProgressEvent> q = ring.computeIfAbsent(ev.nodeId(),
                k -> new ArrayDeque<>(props.getRingBuffer().getCapacityPerNode()));
        synchronized (q) {
            if (q.size() >= props.getRingBuffer().getCapacityPerNode()) q.pollFirst();
            q.offerLast(ev);
        }
        if (ev.errorMessage() != null && !ev.errorMessage().isBlank()) {
            Deque<ErrorEntry> e = errors.computeIfAbsent(ev.nodeId(),
                    k -> new ArrayDeque<>(props.getRingBuffer().getCapacityPerNode()));
            synchronized (e) {
                if (e.size() >= props.getRingBuffer().getCapacityPerNode()) e.pollFirst();
                e.offerLast(new ErrorEntry(ev.nodeId(),
                        ev.ts() == null ? Instant.now() : ev.ts(),
                        "ERROR", ev.errorMessage(), null));
            }
        }

        // Durably persist each micro-batch to the unified audit.batch_history. The Spark
        // drivers that POST here are streaming; a batch_history row per progress event lets
        // the UI read batch history straight from Postgres (survives a control-plane restart).
        // Best-effort + async; the in-memory ring above remains the low-latency read path.
        persistBatchHistory(ev);
    }

    private void persistBatchHistory(StreamingProgressEvent ev) {
        if (ev.batchId() == null) {
            return; // only real micro-batches carry a batch id
        }
        String service = auditServiceFor(ev.nodeId());
        String queryName = ev.queryId() != null ? ev.queryId() : ev.nodeId();
        OffsetDateTime endedAt = ev.ts() == null ? null : ev.ts().atOffset(ZoneOffset.UTC);
        OffsetDateTime startedAt = (endedAt != null && ev.batchDurationMs() != null)
                ? endedAt.minusNanos(ev.batchDurationMs() * 1_000_000L) : null;
        boolean failed = ev.errorMessage() != null && !ev.errorMessage().isBlank();
        String status = failed ? "FAILED" : (ev.state() == null ? "OK" : ev.state());
        audit.logBatch(
                service,
                queryName,
                String.valueOf(ev.batchId()),
                startedAt,
                endedAt,
                ev.numInputRows(),
                ev.numInputRows(),          // POC: bronze input == output
                status,
                failed ? ev.errorMessage() : null,
                null,
                ev.lastSnapshotId() == null ? null : String.valueOf(ev.lastSnapshotId()));
    }

    /**
     * Resolve a topology node id to the audit {@code service_name} its batches are keyed by.
     * Streaming nodes carry {@code jobId} = the Spark app name = the service_name the Scala
     * apps write under; everything else falls back to the node id itself.
     */
    private String auditServiceFor(String nodeId) {
        return topology.findNode(nodeId)
                .map(Topology.TopologyNode::jobId)
                .filter(j -> j != null && !j.isBlank())
                .orElse(nodeId);
    }

    public StreamingProgressEvent latest(String nodeId) {
        Deque<StreamingProgressEvent> q = ring.get(nodeId);
        if (q == null) return null;
        synchronized (q) {
            return q.peekLast();
        }
    }

    /**
     * Recent batches for a node, durable-first: reads {@code audit.batch_history} (which both the
     * Spark apps and this service's progress push write) and only falls back to the in-memory ring
     * when audit is disabled or has nothing yet. Newest first.
     */
    public List<BatchSummary> recentBatches(String nodeId, int limit) {
        String service = auditServiceFor(nodeId);
        List<BatchRecord> rows = audit.recentBatches(service, null, Math.max(1, limit));
        if (!rows.isEmpty()) {
            List<BatchSummary> out = new ArrayList<>(rows.size());
            for (BatchRecord r : rows) {
                out.add(new BatchSummary(
                        nodeId,
                        r.getBatchId(),
                        odtToInstant(r.getStartedAt()),
                        odtToInstant(r.getEndedAt()),
                        r.getRowsIn(),
                        r.getRowsOut(),
                        r.getDurationMs(),
                        r.getStatus() == null ? "OK" : r.getStatus(),
                        r.getError()));
            }
            return out;
        }
        return recentBatchesFromRing(nodeId, limit);
    }

    private List<BatchSummary> recentBatchesFromRing(String nodeId, int limit) {
        Deque<StreamingProgressEvent> q = ring.get(nodeId);
        if (q == null) return List.of();
        List<StreamingProgressEvent> snap;
        synchronized (q) { snap = new ArrayList<>(q); }
        Collections.reverse(snap);
        List<BatchSummary> out = new ArrayList<>();
        for (StreamingProgressEvent ev : snap) {
            if (out.size() >= Math.max(1, limit)) break;
            out.add(new BatchSummary(
                    nodeId,
                    ev.batchId() == null ? null : String.valueOf(ev.batchId()),
                    ev.ts(),
                    ev.ts() == null || ev.batchDurationMs() == null
                            ? null : ev.ts().plusMillis(ev.batchDurationMs()),
                    ev.numInputRows(),
                    ev.numInputRows(),       // POC: input==output for bronze
                    ev.batchDurationMs(),
                    ev.state() == null ? "OK" : ev.state(),
                    ev.errorMessage()));
        }
        return out;
    }

    /**
     * Recent errors for a node, durable-first: reads ERROR/FATAL {@code audit.audit_event} rows
     * for this node's service (BATCH_FAILED etc.) and falls back to the in-memory ring when audit
     * is disabled or empty. Newest first.
     */
    public List<ErrorEntry> recentErrors(String nodeId, Instant since) {
        String service = auditServiceFor(nodeId);
        OffsetDateTime sinceOdt = since == null ? null : since.atOffset(ZoneOffset.UTC);
        List<ErrorRow> rows = audit.recentErrors(sinceOdt);
        List<ErrorEntry> fromAudit = new ArrayList<>();
        for (ErrorRow r : rows) {
            if (r.getServiceName() != null && !r.getServiceName().equals(service)) {
                continue;
            }
            fromAudit.add(new ErrorEntry(
                    nodeId,
                    r.getEventTs() == null ? null : r.getEventTs().toInstant(),
                    r.getSeverity() == null ? "ERROR" : r.getSeverity(),
                    errorMessageOf(r),
                    null));
        }
        if (!fromAudit.isEmpty()) {
            return fromAudit;
        }
        return recentErrorsFromRing(nodeId, since);
    }

    private List<ErrorEntry> recentErrorsFromRing(String nodeId, Instant since) {
        Deque<ErrorEntry> q = errors.get(nodeId);
        if (q == null) return List.of();
        List<ErrorEntry> snap;
        synchronized (q) { snap = new ArrayList<>(q); }
        if (since == null) return snap;
        List<ErrorEntry> filtered = new ArrayList<>();
        for (ErrorEntry e : snap) {
            if (e.ts() != null && !e.ts().isBefore(since)) filtered.add(e);
        }
        return filtered;
    }

    private static String errorMessageOf(ErrorRow r) {
        if (r.getPayload() != null && r.getPayload().get("error") != null) {
            return String.valueOf(r.getPayload().get("error"));
        }
        return r.getEventType();
    }

    private static Instant odtToInstant(OffsetDateTime odt) {
        return odt == null ? null : odt.toInstant();
    }

    public MetricsSeries series(String nodeId, String metric, Instant from, Instant to) {
        Instant nowMinus = Instant.now().minusSeconds(props.getDefaultWindowMinutes() * 60L);
        Instant lo = from == null ? nowMinus : from;
        Instant hi = to == null ? Instant.now() : to;

        Deque<StreamingProgressEvent> q = ring.get(nodeId);
        List<MetricsSeries.Point> points = new ArrayList<>();
        if (q != null) {
            List<StreamingProgressEvent> snap;
            synchronized (q) { snap = new ArrayList<>(q); }
            for (StreamingProgressEvent ev : snap) {
                if (ev.ts() == null) continue;
                if (ev.ts().isBefore(lo) || ev.ts().isAfter(hi)) continue;
                Double v = pickMetric(ev, metric);
                if (v != null) points.add(new MetricsSeries.Point(ev.ts(), v));
            }
            points.sort(Comparator.comparing(MetricsSeries.Point::ts));
        }
        return new MetricsSeries(nodeId, metric, lo, hi, points);
    }

    private static Double pickMetric(StreamingProgressEvent ev, String metric) {
        if (metric == null) return null;
        return switch (metric.toLowerCase()) {
            case "rowspersec", "rps", "inputrowspersecond" -> ev.inputRowsPerSecond();
            case "processedrowspersec" -> ev.processedRowsPerSecond();
            case "lag", "lagseconds" -> ev.lagSeconds();
            case "batchduration", "batchdurationms" -> ev.batchDurationMs() == null
                    ? null : ev.batchDurationMs().doubleValue();
            case "rowcount" -> ev.rowCount() == null ? null : ev.rowCount().doubleValue();
            case "errorrate" -> ev.errorMessage() == null ? 0.0 : 1.0;
            default -> null;
        };
    }

    /** Used by StatusService to overlay live signals on the topology. */
    public Map<String, StreamingProgressEvent> snapshot() {
        // Return a snapshot of the latest event per node.
        java.util.Map<String, StreamingProgressEvent> out = new java.util.HashMap<>();
        for (var e : ring.entrySet()) {
            synchronized (e.getValue()) {
                StreamingProgressEvent last = e.getValue().peekLast();
                if (last != null) out.put(e.getKey(), last);
            }
        }
        return out;
    }
}
