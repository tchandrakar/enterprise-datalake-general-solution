package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.Topology;
import com.hilabs.lakehouse.control.service.TopologyService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/api/v1/pipeline")
@RequiredArgsConstructor
public class TopologyController {

    private final TopologyService topology;

    /** Full DAG (nodes + edges). Static, refreshed every {@code topology.refresh-seconds}. */
    @GetMapping("/topology")
    public Mono<Topology> topology() {
        return Mono.fromSupplier(topology::getTopology);
    }

    /** Single topology node by id (no live overlay — use /status for that). */
    @GetMapping("/topology/nodes/{nodeId}")
    public Mono<Topology.TopologyNode> node(@PathVariable String nodeId) {
        return Mono.fromCallable(() -> topology.requireNode(nodeId));
    }
}
