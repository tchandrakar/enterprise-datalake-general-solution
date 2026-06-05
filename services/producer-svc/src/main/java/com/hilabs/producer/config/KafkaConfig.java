package com.hilabs.producer.config;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Idempotent, acks=all Kafka publisher config.
 *
 * <p>Settings:
 * <ul>
 *   <li>{@code enable.idempotence=true} + {@code acks=all} — exactly-once-per-broker semantics
 *       (any retried record carries the same producer-epoch+seq so the broker dedupes).</li>
 *   <li>{@code retries=Integer.MAX_VALUE} — bounded only by {@code delivery.timeout.ms} (2 min).</li>
 *   <li>{@code max.in.flight.requests.per.connection=5} — safe upper bound when idempotence is on.</li>
 *   <li>{@code compression.type=lz4} — small JSON envelopes, low CPU.</li>
 * </ul>
 */
@Slf4j
@Configuration
public class KafkaConfig {

    @Value("${kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.client-id:producer-svc}")
    private String clientId;

    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .setSerializationInclusion(JsonInclude.Include.NON_NULL);
    }

    @Bean
    public ProducerFactory<String, String> kafkaProducerFactory() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Exactly-once-into-broker
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        cfg.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        cfg.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Throughput knobs (small JSON, batch a bit).
        cfg.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        cfg.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        // Bound retries — if a broker is down longer than this we surface a failure
        // instead of retrying forever and blocking the WatchService loop.
        cfg.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        cfg.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);

        log.info("Kafka producer configured bootstrap={} clientId={} idempotent=true acks=all",
                bootstrapServers, clientId);
        return new DefaultKafkaProducerFactory<>(cfg);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> pf) {
        KafkaTemplate<String, String> tmpl = new KafkaTemplate<>(pf);
        tmpl.setObservationEnabled(true);
        return tmpl;
    }
}
