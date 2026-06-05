package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Binds the {@code jobs.registry[]} block. Defines the static set of
 * Spark / service jobs the control plane is allowed to act on.
 */
@Data
@Component
@ConfigurationProperties(prefix = "jobs")
public class JobsProps {

    private List<Job> registry = new ArrayList<>();

    @Data
    public static class Job {
        /** Stable identifier (matches topology.json jobId fields). */
        private String id;
        /** Display name. */
        private String name;
        /** SERVICE | SPARK_STREAMING | SPARK_BATCH */
        private String kind = "SPARK_STREAMING";
        /** Fully qualified main class for spark-submit. Null for non-spark jobs. */
        private String mainClass;
        private String description;
    }
}
