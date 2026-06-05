package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.TransformDefinition;
import com.hilabs.lakehouse.control.service.TransformDefinitionService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * CRUD endpoints for no-code silver/gold transform definitions, authored from the
 * UI's "Transform Builder". Each definition is validated against the layer rules
 * (silver reads bronze, gold reads silver) and persisted to
 * {@code control_plane.transform_definition}.
 *
 * <pre>
 *   GET    /api/v1/transform-definitions        (?layer=)  → all definitions
 *   GET    /api/v1/transform-definitions/{id}              → one definition
 *   POST   /api/v1/transform-definitions                   → create (validate + upsert), 201
 *   PUT    /api/v1/transform-definitions/{id}              → update (id from path), 200
 *   DELETE /api/v1/transform-definitions/{id}              → delete, 204
 * </pre>
 *
 * <p>{@link #listEnabled(String)} under {@code /internal/} is read by the Spark
 * "config-transformer" engine; it returns only enabled definitions.
 */
@RestController
@RequiredArgsConstructor
public class TransformDefinitionController {

    private final TransformDefinitionService service;

    /** All definitions, optionally filtered by {@code ?layer=silver|gold}. */
    @GetMapping("/api/v1/transform-definitions")
    public Mono<List<TransformDefinition>> list(@RequestParam(required = false) String layer) {
        return Mono.fromCallable(() -> service.list(layer));
    }

    /** A single definition by id (400 when absent). */
    @GetMapping("/api/v1/transform-definitions/{id}")
    public Mono<TransformDefinition> get(@PathVariable String id) {
        return Mono.fromCallable(() -> service.get(id));
    }

    /** Create a definition (validate + upsert). */
    @PostMapping("/api/v1/transform-definitions")
    @ResponseStatus(HttpStatus.CREATED)
    public Mono<TransformDefinition> create(@RequestBody TransformDefinition definition) {
        return Mono.fromCallable(() -> service.create(definition));
    }

    /** Update a definition; the id is taken from the path (validate + upsert). */
    @PutMapping("/api/v1/transform-definitions/{id}")
    public Mono<TransformDefinition> update(@PathVariable String id,
                                            @RequestBody TransformDefinition definition) {
        return Mono.fromCallable(() -> service.update(id, definition));
    }

    /** Delete a definition by id. */
    @DeleteMapping("/api/v1/transform-definitions/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public Mono<Void> delete(@PathVariable String id) {
        return Mono.fromRunnable(() -> service.delete(id));
    }

    /** Internal: enabled-only definitions for the Spark engine, optionally by {@code ?layer=}. */
    @GetMapping("/internal/transform-definitions")
    public Mono<List<TransformDefinition>> listEnabled(@RequestParam(required = false) String layer) {
        return Mono.fromCallable(() -> service.listEnabled(layer));
    }
}
