package com.hilabs.producer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.audit.AuditService;
import com.hilabs.producer.config.ProducerProperties;
import com.hilabs.producer.model.PointerMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;

/**
 * Serializes the envelope to JSON, picks the topic from the dataset_id -> topic table
 * in {@link ProducerProperties}, and sends with key = {@code dataset_id/event_id}.
 *
 * <p>Keeps a bounded in-memory ring buffer of the last N sent events so the
 * {@code /api/v1/status} endpoint can display recent activity without depending on
 * external systems (Kafka offsets, the consumer side, etc.).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EventPublisher {

    private static final String SERVICE_NAME = "producer-svc";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final ProducerProperties props;
    private final AuditService audit;

    private final Deque<RecentSend> recent = new ArrayDeque<>();

    public CompletableFuture<SendResult<String, String>> publish(PointerMessage msg) {
        String topic = topicForDataset(msg.getDatasetId());
        String key = msg.getDatasetId() + "/" + msg.getEventId();
        String value;
        try {
            value = objectMapper.writeValueAsString(msg);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize PointerMessage", e);
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        record.headers().add("schema_version", msg.getSchemaVersion().getBytes());
        record.headers().add("dataset_id", msg.getDatasetId().getBytes());
        record.headers().add("event_id", msg.getEventId().getBytes());

        log.info("Publishing pointer dataset={} event_id={} -> topic={}",
                msg.getDatasetId(), msg.getEventId(), topic);

        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(record);
        return future.whenComplete((res, err) -> {
            if (err != null) {
                log.error("Kafka publish failed dataset={} event_id={} topic={}",
                        msg.getDatasetId(), msg.getEventId(), topic, err);
                recordResult(new RecentSend(msg, topic, false, err.getMessage()));
                audit.logEvent(SERVICE_NAME, "POINTER_PUBLISH_FAILED", "ERROR",
                        msg.getDatasetId(), topic,
                        auditPayload(msg, topic, null, null, err.getMessage()));
            } else {
                long partition = res.getRecordMetadata().partition();
                long offset = res.getRecordMetadata().offset();
                log.info("Kafka publish ok dataset={} event_id={} topic={} partition={} offset={}",
                        msg.getDatasetId(), msg.getEventId(), topic, partition, offset);
                recordResult(new RecentSend(msg, topic, true, null));
                audit.logEvent(SERVICE_NAME, "POINTER_PUBLISHED", "INFO",
                        msg.getDatasetId(), topic,
                        auditPayload(msg, topic, partition, offset, null));
            }
        });
    }

    /** Flattened envelope view persisted as the {@code audit_event.payload} JSONB. */
    private static Map<String, Object> auditPayload(PointerMessage msg, String topic,
                                                    Long partition, Long offset, String error) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("eventId", msg.getEventId());
        p.put("datasetId", msg.getDatasetId());
        p.put("datasetVersion", msg.getDatasetVersion());
        p.put("s3Path", msg.getS3Path());
        p.put("format", msg.getFormat());
        p.put("ingestMode", msg.getIngestMode() == null ? null : msg.getIngestMode().wire());
        p.put("rowCountHint", msg.getRowCountHint());
        p.put("checksumMd5", msg.getChecksumMd5());
        p.put("producerId", msg.getProducerId());
        p.put("topic", topic);
        if (partition != null) {
            p.put("kafkaPartition", partition);
        }
        if (offset != null) {
            p.put("kafkaOffset", offset);
        }
        if (error != null) {
            p.put("error", error);
        }
        return p;
    }

    String topicForDataset(String datasetId) {
        String topic = props.getTopics().get(datasetId);
        if (topic == null || topic.isBlank()) {
            throw new NoSuchElementException("No kafka topic mapped for dataset_id=" + datasetId);
        }
        return topic;
    }

    private void recordResult(RecentSend rs) {
        synchronized (recent) {
            recent.addFirst(rs);
            while (recent.size() > props.getStatus().getRecentEventBuffer()) {
                recent.removeLast();
            }
        }
    }

    public List<RecentSend> recent() {
        synchronized (recent) {
            return Collections.unmodifiableList(new ArrayList<>(recent));
        }
    }

    public record RecentSend(PointerMessage message,
                             String topic,
                             boolean success,
                             String error) {}
}
