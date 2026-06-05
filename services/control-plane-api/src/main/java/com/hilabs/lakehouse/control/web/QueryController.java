package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.QueryRequest;
import com.hilabs.lakehouse.control.model.QueryResponse;
import com.hilabs.lakehouse.control.service.TrinoService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/query")
@RequiredArgsConstructor
public class QueryController {

    private final TrinoService trino;

    /** Synchronous (from the caller's perspective) Trino query. */
    @PostMapping
    public Mono<QueryResponse> execute(@Valid @RequestBody QueryRequest req) {
        return Mono.fromCallable(() -> trino.execute(req))
                .subscribeOn(Schedulers.boundedElastic());
    }

    /** Iceberg time-travel — wraps {@link TrinoService#buildTimeTravelSql}. */
    @PostMapping("/time-travel")
    public Mono<QueryResponse> timeTravel(@Valid @RequestBody QueryRequest req) {
        String travelSql = trino.buildTimeTravelSql(req.sql(), req.asOfSnapshotId(), req.asOfTimestamp());
        QueryRequest wrapped = new QueryRequest(travelSql, req.limit(), req.timeoutMs(),
                req.catalog(), req.schema(), req.asOfSnapshotId(), req.asOfTimestamp());
        return Mono.fromCallable(() -> trino.execute(wrapped))
                .subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/{id}/status")
    public Mono<QueryResponse> status(@PathVariable("id") String queryId) {
        return Mono.fromCallable(() -> trino.status(queryId));
    }

    @DeleteMapping("/{id}")
    public Mono<Map<String, Object>> cancel(@PathVariable("id") String queryId) {
        return Mono.fromCallable(() -> trino.cancel(queryId))
                .map(cancelled -> Map.of("queryId", queryId, "cancelled", cancelled));
    }
}
