package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.SnapshotEntry;
import com.hilabs.lakehouse.control.service.IcebergService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Snapshot-centric routes. The bulk of snapshot endpoints live under
 * {@link TablesController} (because they're scoped to a single table); this
 * controller exposes the few cross-table shortcuts the UI needs.
 */
@RestController
@RequestMapping("/api/v1/snapshots")
@RequiredArgsConstructor
public class SnapshotsController {

    private final IcebergService iceberg;

    @GetMapping("/{ns}/{t}")
    public Flux<SnapshotEntry> list(@PathVariable String ns, @PathVariable String t) {
        return Mono.fromCallable(() -> iceberg.listSnapshots(ns, t))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable);
    }

    @GetMapping("/{ns}/{t}/{snapshotId}")
    public Mono<SnapshotEntry> get(@PathVariable String ns,
                                   @PathVariable String t,
                                   @PathVariable long snapshotId) {
        return Mono.fromCallable(() -> iceberg.getSnapshot(ns, t, snapshotId))
                .subscribeOn(Schedulers.boundedElastic());
    }
}
