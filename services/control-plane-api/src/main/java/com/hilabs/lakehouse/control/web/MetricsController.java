package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.MetricsSeries;
import com.hilabs.lakehouse.control.service.MetricsService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.format.DateTimeParseException;

@RestController
@RequestMapping("/api/v1/metrics")
@RequiredArgsConstructor
public class MetricsController {

    private final MetricsService metrics;

    @GetMapping("/series")
    public Mono<MetricsSeries> series(@RequestParam String node,
                                      @RequestParam(defaultValue = "rowsPerSec") String metric,
                                      @RequestParam(required = false) String from,
                                      @RequestParam(required = false) String to) {
        Instant fromI = parse("from", from);
        Instant toI = parse("to", to);
        return Mono.fromCallable(() -> metrics.series(node, metric, fromI, toI));
    }

    private static Instant parse(String field, String value) {
        if (value == null || value.isBlank()) return null;
        try { return Instant.parse(value); }
        catch (DateTimeParseException e) {
            throw new BadRequestException("Invalid '" + field + "' (ISO-8601): " + value);
        }
    }
}
