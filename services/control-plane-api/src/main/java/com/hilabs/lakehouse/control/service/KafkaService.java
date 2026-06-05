package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.config.KafkaProps;
import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.exception.NotFoundException;
import com.hilabs.lakehouse.control.exception.UpstreamException;
import com.hilabs.lakehouse.control.model.KafkaLag;
import com.hilabs.lakehouse.control.model.KafkaMessage;
import com.hilabs.lakehouse.control.model.KafkaTopicInfo;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Kafka admin helpers and topic peek. Uses the official AdminClient for
 * metadata + lag math, and a per-call KafkaConsumer in {@code assign()} mode
 * for peeks. No long-lived consumers are kept around.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaService {

    private final AdminClient admin;
    private final KafkaProps props;
    private final ObjectMapper mapper;

    public Collection<String> registeredTopics() {
        return new LinkedHashSet<>(props.getTopics().values());
    }

    // ----------------- topic info / list -----------------

    public List<KafkaTopicInfo> listTopics() {
        try {
            ListTopicsResult listed = admin.listTopics();
            Set<String> names = listed.names().get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);
            // Filter to topics we manage (or that look like ingest topics).
            Set<String> shown = new LinkedHashSet<>(registeredTopics());
            shown.addAll(names.stream()
                    .filter(n -> n.startsWith("ingest.events."))
                    .toList());
            List<KafkaTopicInfo> infos = new ArrayList<>();
            for (String n : shown) {
                try {
                    infos.add(describeTopic(n));
                } catch (NotFoundException e) {
                    log.debug("Topic {} declared but not yet created", n);
                }
            }
            return infos;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new UpstreamException("kafka", "interrupted listing topics", ie);
        } catch (ExecutionException | TimeoutException e) {
            throw new UpstreamException("kafka", "list topics failed: " + e.getMessage(), e);
        }
    }

    public KafkaTopicInfo describeTopic(String name) {
        try {
            TopicDescription desc = admin.describeTopics(List.of(name))
                    .topicNameValues().get(name)
                    .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);

            List<TopicPartitionInfo> parts = desc.partitions();
            List<KafkaTopicInfo.PartitionInfo> partOut = new ArrayList<>();
            Map<TopicPartition, OffsetSpec> earliestSpec = new HashMap<>();
            Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
            for (TopicPartitionInfo p : parts) {
                TopicPartition tp = new TopicPartition(name, p.partition());
                earliestSpec.put(tp, OffsetSpec.earliest());
                latestSpec.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest = admin.listOffsets(earliestSpec).all()
                    .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest = admin.listOffsets(latestSpec).all()
                    .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);

            long minE = Long.MAX_VALUE, maxL = Long.MIN_VALUE;
            long totalMessages = 0L;
            int replicationFactor = parts.isEmpty() ? 0 : parts.get(0).replicas().size();
            for (TopicPartitionInfo p : parts) {
                TopicPartition tp = new TopicPartition(name, p.partition());
                long e = earliest.get(tp).offset();
                long l = latest.get(tp).offset();
                minE = Math.min(minE, e);
                maxL = Math.max(maxL, l);
                totalMessages += Math.max(0, l - e);
                partOut.add(new KafkaTopicInfo.PartitionInfo(
                        p.partition(),
                        p.leader() == null ? null : p.leader().id(),
                        p.replicas().stream().map(Node::id).toList(),
                        p.isr().stream().map(Node::id).toList(),
                        e, l));
            }
            return new KafkaTopicInfo(
                    name,
                    parts.size(),
                    replicationFactor,
                    Map.of(),    // configs deliberately omitted; can be wired with describeConfigs() later
                    partOut,
                    totalMessages,
                    minE == Long.MAX_VALUE ? null : minE,
                    maxL == Long.MIN_VALUE ? null : maxL);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new UpstreamException("kafka", "interrupted describing topic", ie);
        } catch (ExecutionException ee) {
            if (ee.getCause() instanceof UnknownTopicOrPartitionException) {
                throw new NotFoundException("topic not found: " + name);
            }
            throw new UpstreamException("kafka", "describe topic " + name + " failed: " + ee.getMessage(), ee);
        } catch (TimeoutException te) {
            throw new UpstreamException("kafka", "describe topic " + name + " timed out", te);
        }
    }

    // ----------------- peek -----------------

    public List<KafkaMessage> peek(String topic, int limit) {
        int cap = Math.max(1, Math.min(limit, props.getPeek().getMaxRecords()));
        List<KafkaMessage> out = new ArrayList<>(cap);

        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "control-plane-peek");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, cap);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "control-plane-peek-" + System.nanoTime());
        p.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.getPeek().getPollTimeoutMs() + 2_000);

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(p)) {
            List<TopicPartition> parts;
            try {
                parts = consumer.partitionsFor(topic).stream()
                        .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
            } catch (Exception e) {
                throw new NotFoundException("topic not found: " + topic);
            }
            consumer.assign(parts);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(parts, Duration.ofMillis(props.getPeek().getPollTimeoutMs()));
            for (TopicPartition tp : parts) {
                long end = endOffsets.getOrDefault(tp, 0L);
                long start = Math.max(0L, end - Math.max(1, cap));
                consumer.seek(tp, start);
            }
            long deadline = System.currentTimeMillis() + props.getPeek().getPollTimeoutMs();
            while (out.size() < cap && System.currentTimeMillis() < deadline) {
                ConsumerRecords<byte[], byte[]> recs = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<byte[], byte[]> r : recs) {
                    out.add(toMessage(r));
                    if (out.size() >= cap) break;
                }
            }
            return out;
        } catch (NotFoundException e) {
            throw e;
        } catch (Exception e) {
            throw new UpstreamException("kafka", "peek " + topic + " failed: " + e.getMessage(), e);
        }
    }

    private KafkaMessage toMessage(ConsumerRecord<byte[], byte[]> r) {
        String key = r.key() == null ? null : new String(r.key(), StandardCharsets.UTF_8);
        Object value = decodeJsonOrString(r.value());
        Map<String, String> headers = new LinkedHashMap<>();
        if (r.headers() != null) {
            r.headers().forEach(h ->
                    headers.put(h.key(), h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8)));
        }
        return new KafkaMessage(
                r.topic(), r.partition(), r.offset(),
                Instant.ofEpochMilli(r.timestamp()),
                key, value, headers);
    }

    private Object decodeJsonOrString(byte[] v) {
        if (v == null) return null;
        try {
            String s = new String(v, StandardCharsets.UTF_8);
            JsonNode tree = mapper.readTree(s);
            return tree;
        } catch (Exception e) {
            return new String(v, StandardCharsets.UTF_8);
        }
    }

    // ----------------- lag -----------------

    public KafkaLag lag(String topic) {
        try {
            // 1. partition end offsets
            TopicDescription desc;
            try {
                desc = admin.describeTopics(List.of(topic)).topicNameValues().get(topic)
                        .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (ExecutionException ee) {
                if (ee.getCause() instanceof UnknownTopicOrPartitionException) {
                    throw new NotFoundException("topic not found: " + topic);
                }
                throw ee;
            }
            Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
            for (TopicPartitionInfo p : desc.partitions()) {
                latestSpec.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest = admin.listOffsets(latestSpec).all()
                    .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);

            // 2. consumer-group offsets for any group that committed against this topic
            Collection<ConsumerGroupListing> groups = admin.listConsumerGroups().all()
                    .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);

            List<KafkaLag.GroupLag> groupLags = new ArrayList<>();
            long topicTotalLag = 0L;

            for (ConsumerGroupListing g : groups) {
                String gid = g.groupId();
                ListConsumerGroupOffsetsResult res = admin.listConsumerGroupOffsets(gid);
                Map<TopicPartition, OffsetAndMetadata> offsets;
                try {
                    offsets = res.partitionsToOffsetAndMetadata().get(
                            props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    continue;
                }
                Map<TopicPartition, OffsetAndMetadata> filtered = offsets.entrySet().stream()
                        .filter(e -> topic.equals(e.getKey().topic()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                if (filtered.isEmpty()) continue;

                long groupTotal = 0L;
                List<KafkaLag.PartitionLag> partLags = new ArrayList<>();
                for (Map.Entry<TopicPartition, OffsetAndMetadata> e : filtered.entrySet()) {
                    long endOff = latest.getOrDefault(e.getKey(),
                            new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty())).offset();
                    long committed = e.getValue().offset();
                    long lag = Math.max(0L, endOff - committed);
                    groupTotal += lag;
                    partLags.add(new KafkaLag.PartitionLag(e.getKey().partition(), committed, endOff, lag));
                }
                topicTotalLag += groupTotal;
                String state = "UNKNOWN";
                try {
                    ConsumerGroupDescription cd = admin.describeConsumerGroups(List.of(gid))
                            .describedGroups().get(gid)
                            .get(props.getAdmin().getRequestTimeoutMs(), TimeUnit.MILLISECONDS);
                    state = cd.state().toString();
                } catch (Exception ignored) {}
                groupLags.add(new KafkaLag.GroupLag(gid, state, groupTotal, partLags));
            }
            return new KafkaLag(topic, topicTotalLag, groupLags);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new UpstreamException("kafka", "interrupted computing lag", ie);
        } catch (ExecutionException | TimeoutException e) {
            throw new UpstreamException("kafka", "lag " + topic + " failed: " + e.getMessage(), e);
        }
    }

    // ----------------- test seam -----------------

    /**
     * Pure-function lag math, exposed for unit tests.
     */
    public static long computePartitionLag(long endOffset, long committedOffset) {
        if (endOffset < 0 || committedOffset < 0) throw new BadRequestException("offsets must be >= 0");
        return Math.max(0L, endOffset - committedOffset);
    }
}
