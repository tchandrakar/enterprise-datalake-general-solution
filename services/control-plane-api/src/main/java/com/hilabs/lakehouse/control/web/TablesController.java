package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.QueryRequest;
import com.hilabs.lakehouse.control.model.QueryResponse;
import com.hilabs.lakehouse.control.model.SchemaHistoryEntry;
import com.hilabs.lakehouse.control.model.SnapshotEntry;
import com.hilabs.lakehouse.control.model.TableSummary;
import com.hilabs.lakehouse.control.service.IcebergService;
import com.hilabs.lakehouse.control.service.TrinoService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@RestController
@RequestMapping("/api/v1/tables")
@RequiredArgsConstructor
public class TablesController {

    private final IcebergService iceberg;
    private final TrinoService trino;

    @GetMapping
    public Flux<TableSummary> listTables(@RequestParam(required = false) String layer) {
        return Flux.fromIterable(iceberg.listTables(layer));
    }

    @GetMapping("/{ns}/{t}")
    public Mono<TableSummary> describe(@PathVariable String ns, @PathVariable String t) {
        return Mono.fromCallable(() -> iceberg.describeTable(ns, t))
                .subscribeOn(Schedulers.boundedElastic());
    }

    /** Sample N rows via Trino. */
    @GetMapping("/{ns}/{t}/sample")
    public Mono<QueryResponse> sample(@PathVariable String ns, @PathVariable String t,
                                       @RequestParam(defaultValue = "100") int limit) {
        if (limit <= 0) throw new BadRequestException("limit must be > 0");
        String sql = "SELECT * FROM " + quote(ns) + "." + quote(t);
        return Mono.fromCallable(() -> trino.execute(
                        new QueryRequest(sql, limit, null, "lakehouse", ns, null, null)))
                .subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/{ns}/{t}/snapshots")
    public Flux<SnapshotEntry> snapshots(@PathVariable String ns, @PathVariable String t) {
        return Mono.fromCallable(() -> iceberg.listSnapshots(ns, t))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable);
    }

    /** Sample N rows from a specific snapshot via Trino time-travel. */
    @GetMapping("/{ns}/{t}/snapshots/{snapshotId}/sample")
    public Mono<QueryResponse> snapshotSample(@PathVariable String ns,
                                              @PathVariable String t,
                                              @PathVariable long snapshotId,
                                              @RequestParam(defaultValue = "100") int limit) {
        String base = "SELECT * FROM " + quote(ns) + "." + quote(t);
        String travel = trino.buildTimeTravelSql(base, snapshotId, null);
        return Mono.fromCallable(() -> trino.execute(
                        new QueryRequest(travel, limit, null, "lakehouse", ns, snapshotId, null)))
                .subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/{ns}/{t}/schema/history")
    public Flux<SchemaHistoryEntry> schemaHistory(@PathVariable String ns, @PathVariable String t) {
        return Mono.fromCallable(() -> iceberg.schemaHistory(ns, t))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable);
    }

    /** Quote an identifier with double-quotes (Trino style) only if needed. */
    private static String quote(String ident) {
        if (ident == null) throw new BadRequestException("identifier required");
        if (ident.matches("[A-Za-z_][A-Za-z0-9_]*")) return ident;
        return "\"" + ident.replace("\"", "\"\"") + "\"";
    }
}
