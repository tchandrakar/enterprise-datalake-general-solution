package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

/**
 * DAG envelope returned by GET /api/v1/pipeline/topology.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Topology(
        String version,
        String name,
        String description,
        List<String> layers,
        List<TopologyNode> nodes,
        List<TopologyEdge> edges
) {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record TopologyNode(
            String id,
            String label,
            /** source | service | topic | spark_streaming | spark_batch | table | query */
            String kind,
            String layer,
            String icon,
            String jobId,
            /**
             * Fine-grained node TYPE driving the UI's per-type settings + drilldown
             * (nodeTypeConfig). E.g. {@code producer}, {@code kafka_topic},
             * {@code bronze_ingestor}, {@code silver_transformer}, {@code gold_transformer},
             * {@code bronze_table}, {@code silver_table}, {@code gold_table}, {@code trino}.
             * Optional — the UI falls back to {@code kind} when absent.
             */
            String type,
            /**
             * Docker {@code container_name} for spark/streaming nodes, used to tail
             * live job logs via {@code GET /pipeline/nodes/{id}/logs}. Null for
             * nodes that don't map to a single container (tables, kafka, trino).
             */
            String containerName,
            /** Spark UI URL for a streaming node (e.g. {@code http://localhost:4040}). */
            String sparkUiUrl,
            /** Kafka topic name for {@code kafka_topic} nodes (drives lag/peek drilldown). */
            String topic,
            TableRef table,
            List<String> datasets,
            Map<String, Object> meta
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record TopologyEdge(
            String id,
            String source,
            String target,
            String label
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record TableRef(
            String namespace,
            String name
    ) {}
}
