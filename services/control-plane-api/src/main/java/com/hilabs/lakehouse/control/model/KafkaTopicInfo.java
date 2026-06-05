package com.hilabs.lakehouse.control.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkaTopicInfo(
        String name,
        Integer partitions,
        Integer replicationFactor,
        Map<String, String> configs,
        List<PartitionInfo> partitionDetails,
        Long totalMessages,
        Long earliestOffset,
        Long latestOffset
) {

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record PartitionInfo(
            int partition,
            Integer leader,
            List<Integer> replicas,
            List<Integer> inSyncReplicas,
            Long earliestOffset,
            Long latestOffset
    ) {}
}
