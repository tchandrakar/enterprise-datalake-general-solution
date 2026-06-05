package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkaLag(
        String topic,
        Long totalLag,
        List<GroupLag> consumerGroups
) {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record GroupLag(
            String groupId,
            String state,
            Long totalLag,
            List<PartitionLag> partitions
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record PartitionLag(
            int partition,
            Long committedOffset,
            Long endOffset,
            Long lag
    ) {}
}
