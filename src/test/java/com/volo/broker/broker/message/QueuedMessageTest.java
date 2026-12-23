package com.volo.broker.broker.message;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueuedMessageTest {

    @Test
    void defaultConstructor_shouldSetUnassignedQueueOffset() {
        QueuedMessage message = new QueuedMessage(
                1L,
                "payload".getBytes(),
                Map.of(),
                "orders.created",
                1000L,
                false,
                0
        );

        assertThat(message.getQueueOffset()).isEqualTo(QueuedMessage.UNASSIGNED_QUEUE_OFFSET);
        assertThat(message.hasQueueOffset()).isFalse();
    }

    @Test
    void withQueueOffset_shouldReturnCopyWithAssignedOffset() {
        QueuedMessage message = new QueuedMessage(
                1L,
                "payload".getBytes(),
                Map.of("type", "test"),
                "orders.created",
                1000L,
                false,
                0
        );

        QueuedMessage persisted = message.withQueueOffset(42L);

        assertThat(persisted.getQueueOffset()).isEqualTo(42L);
        assertThat(persisted.hasQueueOffset()).isTrue();
        assertThat(persisted.getMessageId()).isEqualTo(message.getMessageId());
        assertThat(persisted.getPayload()).isSameAs(message.getPayload());
        assertThat(persisted.getHeaders()).isSameAs(message.getHeaders());
        assertThat(message.hasQueueOffset()).isFalse();
    }

    @Test
    void withQueueOffset_shouldRejectNegativeOffset() {
        QueuedMessage message = new QueuedMessage(
                1L,
                "payload".getBytes(),
                Map.of(),
                "orders.created",
                1000L,
                false,
                0
        );

        assertThatThrownBy(() -> message.withQueueOffset(-1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void asRedelivered_shouldMarkMessageAsRedeliveredAndIncrementAttempt() {
        QueuedMessage message = new QueuedMessage(
                1L,
                "payload".getBytes(),
                Map.of("type", "test"),
                "orders.created",
                1000L,
                false,
                0,
                7L
        );

        QueuedMessage redelivered = message.asRedelivered();

        assertThat(redelivered.getMessageId()).isEqualTo(1L);
        assertThat(redelivered.isRedelivered()).isTrue();
        assertThat(redelivered.getDeliveryAttempt()).isEqualTo(1);
        assertThat(redelivered.getQueueOffset()).isEqualTo(7L);
        assertThat(redelivered.getPayload()).isSameAs(message.getPayload());
        assertThat(redelivered.getHeaders()).isSameAs(message.getHeaders());
        assertThat(redelivered.sizeBytes()).isEqualTo(message.sizeBytes());
    }

    @Test
    void sizeBytes_shouldIncludePayloadAndHeaders() {
        QueuedMessage message = new QueuedMessage(
                1L,
                "payload".getBytes(),
                Map.of("h1", "v1", "h2", "v2"),
                "orders.created",
                1000L,
                false,
                0
        );

        assertThat(message.sizeBytes()).isGreaterThanOrEqualTo("payload".getBytes().length);
    }

    @Test
    void constructor_shouldProtectPayloadFromExternalMutation() {
        byte[] payload = "payload".getBytes();

        QueuedMessage message = new QueuedMessage(
                1L,
                payload,
                Map.of(),
                "orders.created",
                1000L,
                false,
                0
        );

        payload[0] = 'X';

        assertThat(new String(message.getPayload().toByteArray())).isEqualTo("payload");
    }
}