package com.volo.broker.transport.grpc.codec.outbound;

import com.google.protobuf.CodedOutputStream;
import com.volo.broker.broker.message.QueuedMessage;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Objects;

/**
 * Computes the exact Protobuf wire-size breakdown ({@link DeliveryFrameLayout}) for outbound
 * {@link com.custombroker.grpc.BrokerResponse} delivery frames without allocating buffers.
 */
@Component
public class DeliveryFrameLayoutCalculator {

    public DeliveryFrameLayout measure(long deliveryTag, QueuedMessage message) {
        Objects.requireNonNull(message, "message must not be null");

        int payloadSize = message.getPayload().size();
        int headersSize = computeHeadersSize(message.getHeaders());
        int messageSize = computeMessageSize(message, headersSize, payloadSize);
        int deliverySize = computeDeliverySize(deliveryTag, message, messageSize);
        int totalStreamSize = CodedOutputStream.computeTagSize(DeliveryWireSchema.RESPONSE_DELIVERY_FIELD)
                + CodedOutputStream.computeUInt32SizeNoTag(deliverySize)
                + deliverySize;
        int prefixLength = totalStreamSize - payloadSize;

        return new DeliveryFrameLayout(deliverySize, messageSize, payloadSize, prefixLength, totalStreamSize);
    }

    private int computeHeadersSize(Map<String, String> headers) {
        if (headers == null || headers.isEmpty()) {
            return 0;
        }
        int total = 0;
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            int entryContent = DeliveryWireSchema.computeHeaderEntryContentSize(entry.getKey(), entry.getValue());
            total += CodedOutputStream.computeTagSize(DeliveryWireSchema.MESSAGE_HEADERS_FIELD)
                    + CodedOutputStream.computeUInt32SizeNoTag(entryContent)
                    + entryContent;
        }
        return total;
    }

    private int computeMessageSize(QueuedMessage message, int headersSize, int payloadSize) {
        int size = 0;
        if (message.getMessageId() != 0) {
            size += CodedOutputStream.computeInt64Size(DeliveryWireSchema.MESSAGE_ID_FIELD, message.getMessageId());
        }
        if (DeliveryWireSchema.isNotEmpty(message.getRoutingKey())) {
            size += CodedOutputStream.computeStringSize(
                    DeliveryWireSchema.MESSAGE_ROUTING_KEY_FIELD, message.getRoutingKey());
        }
        size += headersSize;
        if (message.getCreatedAt() != 0) {
            size += CodedOutputStream.computeInt64Size(
                    DeliveryWireSchema.MESSAGE_TIMESTAMP_FIELD, message.getCreatedAt());
        }
        if (payloadSize > 0) {
            size += CodedOutputStream.computeTagSize(DeliveryWireSchema.MESSAGE_PAYLOAD_FIELD)
                    + CodedOutputStream.computeUInt32SizeNoTag(payloadSize);
        }
        return size + payloadSize;
    }

    private int computeDeliverySize(long deliveryTag, QueuedMessage message, int messageSize) {
        int size = 0;
        if (deliveryTag != 0) {
            size += CodedOutputStream.computeInt64Size(DeliveryWireSchema.DELIVERY_TAG_FIELD, deliveryTag);
        }
        if (message.isRedelivered()) {
            size += CodedOutputStream.computeBoolSize(DeliveryWireSchema.DELIVERY_REDELIVERED_FIELD, true);
        }
        if (message.getDeliveryAttempt() != 0) {
            size += CodedOutputStream.computeInt32Size(
                    DeliveryWireSchema.DELIVERY_ATTEMPT_FIELD, message.getDeliveryAttempt());
        }
        // Nested Message is written last so raw payload bytes sit at the tail of the frame
        size += CodedOutputStream.computeTagSize(DeliveryWireSchema.DELIVERY_MESSAGE_FIELD)
                + CodedOutputStream.computeUInt32SizeNoTag(messageSize)
                + messageSize;
        return size;
    }
}
