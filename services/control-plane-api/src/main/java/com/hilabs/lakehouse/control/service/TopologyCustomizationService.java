package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.TopologyOverlay;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * Business layer for the "Customize DAG" overlay. Validates and normalizes the
 * overlay on the way in, then delegates persistence to
 * {@link TopologyCustomizationRepository}. The merge with the static topology is
 * performed in the UI (live status still binds to base nodes by id), so this
 * service treats the overlay as an opaque, validated document.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TopologyCustomizationService {

    private final TopologyCustomizationRepository repository;

    /** Current overlay, or {@link TopologyOverlay#empty()} when nothing is saved. */
    public TopologyOverlay get() {
        return repository.load();
    }

    /** Validate + normalize, then upsert. Returns the stored overlay (stamped). */
    public TopologyOverlay save(TopologyOverlay overlay) {
        TopologyOverlay normalized = normalize(overlay);
        validate(normalized);
        TopologyOverlay saved = repository.save(normalized);
        log.info("topology overlay saved: addedNodes={} removedNodes={} renamed={} addedEdges={} removedEdges={}",
                saved.addedNodes().size(), saved.removedNodeIds().size(), saved.renamed().size(),
                saved.addedEdges().size(), saved.removedEdgeIds().size());
        return saved;
    }

    /** Clear the overlay back to the default (base) topology. */
    public void reset() {
        repository.clear();
        log.info("topology overlay reset to default");
    }

    // ---------------------------------------------------------------------

    /** Replace any null collections with empty ones so downstream code is null-safe. */
    private static TopologyOverlay normalize(TopologyOverlay o) {
        if (o == null) {
            return TopologyOverlay.empty();
        }
        return new TopologyOverlay(
                o.addedNodes() == null ? List.of() : o.addedNodes(),
                o.removedNodeIds() == null ? List.of() : o.removedNodeIds(),
                o.renamed() == null ? Map.of() : o.renamed(),
                o.addedEdges() == null ? List.of() : o.addedEdges(),
                o.removedEdgeIds() == null ? List.of() : o.removedEdgeIds(),
                null);
    }

    /** Light structural validation — surfaces a 400 (vs. persisting a broken overlay). */
    private static void validate(TopologyOverlay o) {
        for (TopologyOverlay.OverlayNode n : o.addedNodes()) {
            if (n == null || isBlank(n.id())) {
                throw new BadRequestException("each added node requires a non-blank id");
            }
        }
        for (TopologyOverlay.OverlayEdge e : o.addedEdges()) {
            if (e == null || isBlank(e.id()) || isBlank(e.source()) || isBlank(e.target())) {
                throw new BadRequestException("each added edge requires id, source and target");
            }
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
