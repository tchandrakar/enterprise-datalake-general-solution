package com.hilabs.lakehouse.control.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.config.TopologyProps;
import com.hilabs.lakehouse.control.model.Topology;
import com.hilabs.lakehouse.control.service.TopologyService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bootstraps TopologyService against the bundled classpath JSON and exercises
 * the controller endpoints directly (no Spring context). Verifies:
 *
 * <ul>
 *   <li>topology() returns all declared nodes/edges.</li>
 *   <li>node(id) returns the expected node for a known id.</li>
 *   <li>node(id) throws NotFoundException for an unknown id.</li>
 * </ul>
 */
class TopologyControllerTest {

    private static TopologyController controller;
    private static TopologyService topologyService;

    @BeforeAll
    static void setup() throws Exception {
        TopologyProps props = new TopologyProps();
        props.setResource("classpath:topology.json");
        ObjectMapper om = new ObjectMapper();

        topologyService = new TopologyService(props, om);
        // inject the resource loader via reflection - simplest way since the field is @Autowired
        var f = TopologyService.class.getDeclaredField("resourceLoader");
        f.setAccessible(true);
        f.set(topologyService, new DefaultResourceLoader());
        topologyService.init();
        controller = new TopologyController(topologyService);
    }

    @Test
    void topologyContainsExpectedNodes() {
        StepVerifier.create(controller.topology())
                .assertNext(t -> {
                    assertNotNull(t);
                    assertNotNull(t.nodes());
                    assertNotNull(t.edges());
                    // Locked architecture: 1 source + 1 producer + 3 kafka + 1 bronze ingestor
                    // + 6 bronze tables + 1 silver svc + 7 silver tables + 1 gold svc + 5 gold + 1 trino = 27
                    assertEquals(27, t.nodes().size(), "node count must match locked architecture");
                    // Every Iceberg table must have a non-null TableRef.
                    long withTable = t.nodes().stream().filter(n -> n.table() != null).count();
                    assertEquals(6 + 7 + 5, withTable, "bronze (6) + silver (7) + gold (5) tables");
                })
                .verifyComplete();
    }

    @Test
    void getNodeReturnsKnownNode() {
        StepVerifier.create(controller.node("spark.bronze-ingestor"))
                .assertNext(n -> {
                    assertEquals("spark.bronze-ingestor", n.id());
                    assertEquals("spark_streaming", n.kind());
                    assertEquals("bronze-ingestor", n.jobId());
                })
                .verifyComplete();
    }

    @Test
    void unknownNodeThrows() {
        var mono = controller.node("does.not.exist");
        StepVerifier.create(mono)
                .expectErrorMatches(e -> e instanceof com.hilabs.lakehouse.control.exception.NotFoundException
                        && e.getMessage().contains("does.not.exist"))
                .verify();
    }

    @Test
    void topologyEdgesReferenceRealNodes() {
        Topology t = topologyService.getTopology();
        var nodeIds = t.nodes().stream().map(Topology.TopologyNode::id).toList();
        for (Topology.TopologyEdge e : t.edges()) {
            assertTrue(nodeIds.contains(e.source()), "edge " + e.id() + " has unknown source: " + e.source());
            assertTrue(nodeIds.contains(e.target()), "edge " + e.id() + " has unknown target: " + e.target());
        }
    }
}
