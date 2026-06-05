package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.exception.BadRequestException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Verifies the partition-lag arithmetic that drives /api/v1/kafka/topics/{t}/lag
 * — a small but easy-to-misread piece of logic that the rest of the service
 * trusts to be monotonic.
 */
class KafkaServiceLagMathTest {

    @Test
    void lagIsEndMinusCommitted() {
        assertEquals(100L, KafkaService.computePartitionLag(1_000L, 900L));
    }

    @Test
    void lagIsZeroWhenCommittedEqualsEnd() {
        assertEquals(0L, KafkaService.computePartitionLag(42L, 42L));
    }

    @Test
    void lagIsZeroWhenCommittedAhead() {
        // Can happen during rebalance / offset reset; we floor at 0.
        assertEquals(0L, KafkaService.computePartitionLag(10L, 25L));
    }

    @Test
    void lagIsZeroForFreshTopic() {
        assertEquals(0L, KafkaService.computePartitionLag(0L, 0L));
    }

    @Test
    void lagRejectsNegativeEndOffset() {
        assertThrows(BadRequestException.class,
                () -> KafkaService.computePartitionLag(-1L, 0L));
    }

    @Test
    void lagRejectsNegativeCommittedOffset() {
        assertThrows(BadRequestException.class,
                () -> KafkaService.computePartitionLag(0L, -1L));
    }

    @Test
    void largeOffsetsDoNotOverflow() {
        long end = Long.MAX_VALUE - 1;
        long committed = Long.MAX_VALUE - 10;
        assertEquals(9L, KafkaService.computePartitionLag(end, committed));
    }
}
