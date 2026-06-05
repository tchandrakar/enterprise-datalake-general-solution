package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.TopologyOverlay;
import com.hilabs.lakehouse.control.service.TopologyCustomizationService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * "Customize DAG" overlay endpoints. The overlay is a shared, server-persisted
 * document (survives restart) that the UI merges on top of the static topology
 * exposed by {@link TopologyController}. Layout/view tweaks (positions, filters,
 * saved views) live in the browser's localStorage and never reach this API.
 *
 * <pre>
 *   GET    /api/v1/pipeline/topology/custom  → saved overlay (or empty overlay)
 *   PUT    /api/v1/pipeline/topology/custom  → upsert the overlay
 *   DELETE /api/v1/pipeline/topology/custom  → reset to default (clear overlay)
 * </pre>
 */
@RestController
@RequestMapping("/api/v1/pipeline/topology/custom")
@RequiredArgsConstructor
public class TopologyCustomizationController {

    private final TopologyCustomizationService customization;

    /** The saved overlay, or an empty overlay ({@code {}}-equivalent) when none is stored. */
    @GetMapping
    public Mono<TopologyOverlay> get() {
        return Mono.fromSupplier(customization::get);
    }

    /** Upsert the overlay; returns the stored overlay stamped with its save time. */
    @PutMapping
    public Mono<TopologyOverlay> put(@RequestBody(required = false) TopologyOverlay overlay) {
        return Mono.fromSupplier(() -> customization.save(
                overlay == null ? TopologyOverlay.empty() : overlay));
    }

    /** Clear the overlay, reverting the effective DAG to the static base topology. */
    @DeleteMapping
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public Mono<Void> delete() {
        return Mono.fromRunnable(customization::reset);
    }
}
