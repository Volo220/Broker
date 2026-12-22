package com.volo.broker.transport.grpc.codec.outbound;

import com.custombroker.grpc.BrokerResponse;
import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.Payload;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeliveryFramePrefixEncoderTest {

    private final DeliveryFrameLayoutCalculator layoutCalculator = new DeliveryFrameLayoutCalculator();
    private final DeliveryFramePrefixEncoder encoder = new DeliveryFramePrefixEncoder();

    @Test
    @DisplayName("measure and writePrefix into byte[] combined with payload produces valid BrokerResponse")
    void writePrefixToByteArray_shouldProduceValidProtobufStream() throws IOException {
        long deliveryTag = 42L;
        long messageId = 1001L;
        String routingKey = "orders.created";
        byte[] payloadBytes = "test-payload-12345".getBytes(StandardCharsets.UTF_8);
        Payload payload = Payload.of(payloadBytes);
        Map<String, String> headers = Map.of("traceId", "tr-001", "source", "checkout");
        long timestamp = 1700000000000L;

        QueuedMessage message = new QueuedMessage(
                messageId,
                payload,
                headers,
                routingKey,
                timestamp,
                false,
                0
        ).asRedelivered();

        DeliveryFrameLayout layout = layoutCalculator.measure(deliveryTag, message);

        assertThat(layout.prefixLength()).isPositive();
        assertThat(layout.payloadSize()).isEqualTo(payloadBytes.length);
        assertThat(layout.totalStreamSize()).isEqualTo(layout.prefixLength() + payloadBytes.length);

        byte[] destination = new byte[4096];
        encoder.writePrefix(deliveryTag, message, layout, destination);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(destination, 0, layout.prefixLength());
        baos.write(payloadBytes);

        byte[] fullBytes = baos.toByteArray();
        assertThat(fullBytes).hasSize(layout.totalStreamSize());

        BrokerResponse parsed = BrokerResponse.parseFrom(fullBytes);
        assertThat(parsed.hasDelivery()).isTrue();
        assertThat(parsed.getDelivery().getDeliveryTag()).isEqualTo(deliveryTag);
        assertThat(parsed.getDelivery().getRedelivered()).isTrue();
        assertThat(parsed.getDelivery().getDeliveryAttempt()).isEqualTo(1);

        com.custombroker.grpc.Message parsedMessage = parsed.getDelivery().getMessage();
        assertThat(parsedMessage.getId()).isEqualTo(messageId);
        assertThat(parsedMessage.getRoutingKey()).isEqualTo(routingKey);
        assertThat(parsedMessage.getTimestamp()).isEqualTo(timestamp);
        assertThat(parsedMessage.getHeadersMap())
                .containsEntry("traceId", "tr-001")
                .containsEntry("source", "checkout");
        assertThat(parsedMessage.getPayload().toByteArray()).isEqualTo(payloadBytes);
    }

    @Test
    @DisplayName("writePrefix into OutputStream produces byte-identical output to byte[] overload")
    void writePrefixToOutputStream_shouldMatchByteArrayOverload() throws IOException {
        long deliveryTag = 7L;
        byte[] payloadBytes = "stream-vs-array".getBytes(StandardCharsets.UTF_8);
        QueuedMessage message = new QueuedMessage(
                2002L,
                Payload.of(payloadBytes),
                Map.of("k1", "v1", "k2", "v2"),
                "payments.settled",
                1700000099999L,
                true,
                3
        );

        DeliveryFrameLayout layout = layoutCalculator.measure(deliveryTag, message);

        byte[] arrayTarget = new byte[layout.prefixLength()];
        encoder.writePrefix(deliveryTag, message, layout, arrayTarget);

        ByteArrayOutputStream streamTarget = new ByteArrayOutputStream();
        encoder.writePrefix(deliveryTag, message, layout, streamTarget);

        assertThat(streamTarget.toByteArray()).isEqualTo(arrayTarget);
    }

    @Test
    @DisplayName("writePrefix into OutputStream supports large headers exceeding 64 KB without OutOfSpaceException")
    void writePrefixToOutputStream_shouldSupportLargeHeaders() throws IOException {
        Map<String, String> largeHeaders = new LinkedHashMap<>();
        String value1Kb = "v".repeat(1024);
        for (int i = 0; i < 64; i++) {
            largeHeaders.put("header-key-" + i, value1Kb);
        }
        byte[] payloadBytes = "payload-after-large-headers".getBytes(StandardCharsets.UTF_8);
        QueuedMessage message = new QueuedMessage(
                9001L,
                Payload.of(payloadBytes),
                largeHeaders,
                "large.headers.queue",
                1700000123456L,
                false,
                0
        );

        DeliveryFrameLayout layout = layoutCalculator.measure(55L, message);
        assertThat(layout.prefixLength()).isGreaterThan(64 * 1024);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        encoder.writePrefix(55L, message, layout, baos);
        baos.write(payloadBytes);

        assertThat(baos.size()).isEqualTo(layout.totalStreamSize());

        BrokerResponse parsed = BrokerResponse.parseFrom(baos.toByteArray());
        assertThat(parsed.getDelivery().getDeliveryTag()).isEqualTo(55L);
        assertThat(parsed.getDelivery().getMessage().getHeadersMap()).hasSize(64);
        assertThat(parsed.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(payloadBytes);
    }

    @Test
    @DisplayName("Encodes message without headers or with empty payload correctly")
    void writePrefix_shouldHandleEmptyHeadersAndEmptyPayload() throws IOException {
        long deliveryTag = 1L;
        QueuedMessage message = new QueuedMessage(
                10L,
                Payload.empty(),
                Map.of(),
                "simple.key",
                123456L,
                false,
                0
        );

        DeliveryFrameLayout layout = layoutCalculator.measure(deliveryTag, message);
        assertThat(layout.totalStreamSize()).isEqualTo(layout.prefixLength());

        byte[] destination = new byte[layout.prefixLength()];
        encoder.writePrefix(deliveryTag, message, layout, destination);

        BrokerResponse parsed = BrokerResponse.parseFrom(destination);
        assertThat(parsed.getDelivery().getDeliveryTag()).isEqualTo(deliveryTag);
        assertThat(parsed.getDelivery().getMessage().getId()).isEqualTo(10L);
        assertThat(parsed.getDelivery().getMessage().getRoutingKey()).isEqualTo("simple.key");
        assertThat(parsed.getDelivery().getMessage().getHeadersMap()).isEmpty();
        assertThat(parsed.getDelivery().getMessage().getPayload().isEmpty()).isTrue();
        assertThat(parsed.getDelivery().getRedelivered()).isFalse();
    }

    @Test
    @DisplayName("writePrefix into byte[] rejects destination smaller than prefixLength")
    void writePrefixToByteArray_shouldRejectTooSmallDestination() {
        QueuedMessage message = new QueuedMessage(
                10L,
                Payload.of("abc".getBytes(StandardCharsets.UTF_8)),
                Map.of(),
                "orders.created",
                123456L,
                false,
                0
        );
        DeliveryFrameLayout layout = layoutCalculator.measure(1L, message);

        byte[] tooSmall = new byte[layout.prefixLength() - 1];
        assertThatThrownBy(() -> encoder.writePrefix(1L, message, layout, tooSmall))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("DeliveryFrameLayout validates non-negative sizes and totalStreamSize invariant")
    void deliveryFrameLayout_shouldValidateInvariants() {
        assertThatThrownBy(() -> new DeliveryFrameLayout(-1, 0, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DeliveryFrameLayout(10, 5, 3, 7, 11))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
