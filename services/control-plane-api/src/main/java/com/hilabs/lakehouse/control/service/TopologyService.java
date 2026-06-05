package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.config.TopologyProps;
import com.hilabs.lakehouse.control.exception.NotFoundException;
import com.hilabs.lakehouse.control.model.Topology;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Loads the static DAG description ({@code topology.json}) from the classpath
 * and exposes lookup helpers. The file is read once at startup; periodic
 * refresh is wired (every {@code topology.refresh-seconds}) but for the POC
 * the topology is effectively static.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TopologyService {

    private final TopologyProps props;
    private final ObjectMapper mapper;
    @Autowired private ResourceLoader resourceLoader;

    private final AtomicReference<Topology> cached = new AtomicReference<>();
    private final AtomicReference<Map<String, Topology.TopologyNode>> nodeIndex = new AtomicReference<>();

    @PostConstruct
    public void init() {
        reload();
    }

    public synchronized void reload() {
        Resource res = resourceLoader.getResource(props.getResource());
        if (!res.exists()) {
            throw new IllegalStateException("topology.resource not found: " + props.getResource());
        }
        try (InputStream is = res.getInputStream()) {
            Topology t = mapper.readValue(is, Topology.class);
            cached.set(t);
            Map<String, Topology.TopologyNode> idx = new LinkedHashMap<>();
            if (t.nodes() != null) {
                for (Topology.TopologyNode n : t.nodes()) {
                    idx.put(n.id(), n);
                }
            }
            nodeIndex.set(Collections.unmodifiableMap(idx));
            log.info("Loaded topology v={} nodes={} edges={}",
                    t.version(),
                    t.nodes() == null ? 0 : t.nodes().size(),
                    t.edges() == null ? 0 : t.edges().size());
        } catch (IOException e) {
            throw new IllegalStateException("Failed to parse topology.json: " + e.getMessage(), e);
        }
    }

    public Topology getTopology() {
        Topology t = cached.get();
        if (t == null) throw new IllegalStateException("Topology not initialised");
        return t;
    }

    public Topology.TopologyNode requireNode(String id) {
        Topology.TopologyNode n = nodeIndex.get().get(id);
        if (n == null) throw new NotFoundException("topology node not found: " + id);
        return n;
    }

    public Optional<Topology.TopologyNode> findNode(String id) {
        return Optional.ofNullable(nodeIndex.get().get(id));
    }

    /** Used by status / metrics endpoints to enumerate node IDs. */
    public Map<String, Topology.TopologyNode> nodeIndex() {
        return nodeIndex.get();
    }
}
