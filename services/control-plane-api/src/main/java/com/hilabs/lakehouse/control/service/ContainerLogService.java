package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.model.NodeLogs;
import com.hilabs.lakehouse.control.model.Topology;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Tails a pipeline node's live process logs by shelling out to the docker CLI on
 * the host (the control plane runs on the host and has docker available).
 *
 * <p>For a spark/streaming node we resolve {@code nodeId → container_name} from
 * the topology metadata ({@link Topology.TopologyNode#containerName()}) and run
 * {@code docker logs --tail <n> <container> 2>&1}. Everything is wrapped so a
 * missing container, missing docker binary, or a slow/hung call returns a
 * graceful {@link NodeLogs#unavailable} (HTTP 200, empty lines + a note) rather
 * than a 5xx — matching the "never crash a panel" contract used elsewhere.
 */
@Slf4j
@Service
public class ContainerLogService {

    /** Hard ceiling on the tail size regardless of what the caller asks for. */
    public static final int MAX_TAIL = 2000;
    private static final int DEFAULT_TAIL = 200;
    /** Wall-clock budget for the docker call; a hung daemon must not block the request thread forever. */
    private static final long TIMEOUT_SECONDS = 8L;

    private final TopologyService topology;

    public ContainerLogService(TopologyService topology) {
        this.topology = topology;
    }

    /**
     * Tail the logs for {@code nodeId}.
     *
     * @param nodeId topology node id
     * @param tail   requested number of trailing lines (clamped to [1, {@value #MAX_TAIL}])
     * @return populated {@link NodeLogs}, or a graceful unavailable result
     */
    public NodeLogs tail(String nodeId, int tail) {
        int n = clampTail(tail);

        Optional<Topology.TopologyNode> node = topology.findNode(nodeId);
        if (node.isEmpty()) {
            return NodeLogs.unavailable(nodeId, null, "unknown node: " + nodeId);
        }

        String container = node.get().containerName();
        if (container == null || container.isBlank()) {
            return NodeLogs.unavailable(nodeId, null,
                    "no log source for this node type (not a containerized streaming job)");
        }

        return tailContainer(nodeId, container, n);
    }

    // ------------------------------------------------------------------

    private NodeLogs tailContainer(String nodeId, String container, int tail) {
        try {
            ProcessBuilder pb = new ProcessBuilder(
                    "docker", "logs", "--tail", String.valueOf(tail), container);
            pb.redirectErrorStream(true); // fold stderr into stdout (== `2>&1`)
            Process proc = pb.start();

            List<String> lines = readAll(proc.getInputStream());
            boolean finished = proc.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (!finished) {
                proc.destroyForcibly();
                return NodeLogs.unavailable(nodeId, container,
                        "logs unavailable (timed out reading docker logs)");
            }

            int exit = proc.exitValue();
            if (exit != 0) {
                // Non-zero usually means "No such container" (not running) — surface
                // it as an empty-but-OK result, putting docker's own message in the note.
                String reason = lines.isEmpty() ? "container not running" : String.join(" ", lines);
                return NodeLogs.unavailable(nodeId, container,
                        "logs unavailable (" + truncateNote(reason) + ")");
            }
            return NodeLogs.of(nodeId, container, lines);
        } catch (Exception e) {
            // Missing docker binary, permission denied, interrupted, etc. — degrade.
            log.debug("docker logs failed for node={} container={}: {}", nodeId, container, e.toString());
            return NodeLogs.unavailable(nodeId, container,
                    "logs unavailable (container not running)");
        }
    }

    private static List<String> readAll(InputStream in) throws Exception {
        List<String> out = new ArrayList<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                out.add(line);
            }
        }
        return out;
    }

    private static int clampTail(int tail) {
        if (tail <= 0) return DEFAULT_TAIL;
        return Math.min(tail, MAX_TAIL);
    }

    private static String truncateNote(String s) {
        String trimmed = s == null ? "" : s.trim();
        return trimmed.length() <= 200 ? trimmed : trimmed.substring(0, 200) + "…";
    }
}
