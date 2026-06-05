package com.hilabs.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Datalake POC producer service.
 *
 * <p>Two ingress paths into the lakehouse pipeline:
 * <ol>
 *   <li>{@code WatcherService} — local drop-watcher on {@code producer.watcher.root}.
 *       Each fully-closed file is uploaded to MinIO and a pointer message is published
 *       on the dataset's Kafka topic.</li>
 *   <li>{@code ReplayController} — REST {@code POST /api/v1/replay} re-emits a pointer
 *       envelope for an object already in S3 (used by the control plane to backfill).</li>
 * </ol>
 */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableAsync
public class ProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProducerApplication.class, args);
    }
}
