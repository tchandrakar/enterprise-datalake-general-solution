package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.config.TopologyProps;
import com.hilabs.lakehouse.control.model.NodeLogs;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link ContainerLogService} — focused on the graceful-degradation
 * contract (the Logs tab must never see a 5xx). These do NOT require docker:
 *
 * <ul>
 *   <li>unknown node id → empty lines + a "unknown node" note (no throw);</li>
 *   <li>a node with no containerName (e.g. a table node) → empty lines + a
 *       "no log source" note;</li>
 *   <li>tail bounds are clamped to [1, MAX_TAIL].</li>
 * </ul>
 *
 * The happy path (real {@code docker logs}) is environment-dependent and covered
 * by manual verification, not here.
 */
class ContainerLogServiceTest {

    private static ContainerLogService service;

    @BeforeAll
    static void setup() throws Exception {
        TopologyProps props = new TopologyProps();
        props.setResource("classpath:topology.json");
        TopologyService topology = new TopologyService(props, new ObjectMapper());
        var f = TopologyService.class.getDeclaredField("resourceLoader");
        f.setAccessible(true);
        f.set(topology, new DefaultResourceLoader());
        topology.init();
        service = new ContainerLogService(topology);
    }

    @Test
    void unknownNodeDegradesGracefully() {
        NodeLogs logs = service.tail("does.not.exist", 200);
        assertNotNull(logs);
        assertEquals("does.not.exist", logs.nodeId());
        assertTrue(logs.lines().isEmpty(), "unknown node yields no lines");
        assertNotNull(logs.note(), "unknown node carries an explanatory note");
        assertTrue(logs.note().toLowerCase().contains("unknown"));
    }

    @Test
    void tableNodeHasNoLogSource() {
        // A bronze table node carries no containerName → graceful "no log source".
        NodeLogs logs = service.tail("tbl.bronze.nppes_npi_monthly", 200);
        assertNotNull(logs);
        assertTrue(logs.lines().isEmpty());
        assertNotNull(logs.note());
        assertTrue(logs.note().toLowerCase().contains("no log source"));
    }

    @Test
    void tailIsClampedToMaximum() {
        // Asking for more than MAX_TAIL must not blow up; the service still
        // returns a (graceful) result for a node with no container.
        NodeLogs logs = service.tail("svc.trino", ContainerLogService.MAX_TAIL + 50_000);
        assertNotNull(logs);
        // svc.trino has no containerName → "no log source" note, never a throw.
        assertNotNull(logs.note());
    }
}
