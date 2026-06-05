package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

/**
 * User-authored DAG overlay, edited from the UI's "Customize DAG" editor and
 * persisted via {@code PUT /api/v1/pipeline/topology/custom}. The UI merges this
 * on top of the static {@link Topology} (base) to produce the effective DAG:
 *
 * <ul>
 *   <li>{@code addedNodes} — brand-new nodes the operator dropped from the palette.</li>
 *   <li>{@code removedNodeIds} — ids (base or added) to drop, along with their edges.</li>
 *   <li>{@code renamed} — id → new label overrides (applied to surviving nodes).</li>
 *   <li>{@code addedEdges} — new edges wired between handles.</li>
 *   <li>{@code removedEdgeIds} — edge ids (base or added) to drop.</li>
 * </ul>
 *
 * <p>The whole record is stored opaquely as a single JSONB document; the backend
 * never interprets the merge semantics (that lives in the UI). It only validates
 * shape on the way in and round-trips it on the way out.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TopologyOverlay(
        List<OverlayNode> addedNodes,
        List<String> removedNodeIds,
        Map<String, String> renamed,
        List<OverlayEdge> addedEdges,
        List<String> removedEdgeIds,
        /** Set on reads; epoch-millis of the last upsert (null when never saved). */
        Long updatedAt
) {

    /** Empty overlay (everything cleared) — returned when nothing has been saved. */
    public static TopologyOverlay empty() {
        return new TopologyOverlay(List.of(), List.of(), Map.of(), List.of(), List.of(), null);
    }

    /** True when the overlay carries no customization at all. */
    public boolean isEmpty() {
        return (addedNodes == null || addedNodes.isEmpty())
                && (removedNodeIds == null || removedNodeIds.isEmpty())
                && (renamed == null || renamed.isEmpty())
                && (addedEdges == null || addedEdges.isEmpty())
                && (removedEdgeIds == null || removedEdgeIds.isEmpty());
    }

    /** Same overlay carrying a fresh {@code updatedAt} stamp (used on read-back). */
    public TopologyOverlay withUpdatedAt(Long ts) {
        return new TopologyOverlay(addedNodes, removedNodeIds, renamed, addedEdges, removedEdgeIds, ts);
    }

    /**
     * A palette-dropped node. Mirrors {@link Topology.TopologyNode} so the UI merge is
     * trivial. {@code @JsonIgnoreProperties} keeps the contract forgiving: the UI may
     * round-trip extra fields (e.g. {@code type}, {@code custom}) we don't model here.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record OverlayNode(
            String id,
            String label,
            /** source | service | topic | spark_streaming | spark_batch | table | query | custom */
            String kind,
            String layer,
            String icon,
            /** Fine-grained node type (see {@link Topology.TopologyNode#type()}). */
            String type,
            /**
             * Free-form per-node metadata edited from the node's Settings panel —
             * e.g. spark {@code triggerInterval}, {@code maxOffsetsPerTrigger},
             * {@code checkpointLocation}. Persisted opaquely; never interpreted server-side.
             */
            Map<String, Object> meta
    ) {}

    /** A user-wired edge. Mirrors {@link Topology.TopologyEdge}. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record OverlayEdge(
            String id,
            String source,
            String target,
            String label
    ) {}
}
