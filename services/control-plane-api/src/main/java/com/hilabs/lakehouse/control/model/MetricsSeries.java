package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record MetricsSeries(
        String nodeId,
        String metric,
        Instant from,
        Instant to,
        List<Point> points
) {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Point(
            Instant ts,
            Double value
    ) {}
}
