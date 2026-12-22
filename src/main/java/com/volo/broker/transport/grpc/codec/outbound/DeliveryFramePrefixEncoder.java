package com.volo.broker.transport.grpc.codec.outbound;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import com.volo.broker.broker.message.QueuedMessage;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Map;
import java.util.Objects;

/**
 * Encodes the Protobuf frame prefix for outbound {@link com.custombroker.grpc.BrokerResponse}
 * deliveries, placing the payload field tag and length at the end of the prefix so raw payload
 * bytes can follow directly without copying.
 */
@Component
public class DeliveryFramePrefixEncoder {

    private static final int STREAM_FALLBACK_BUFFER_BYTES = 4096;

    public void writePrefix(
            long deliveryTag,
            QueuedMessage message,
            DeliveryFrameLayout layout,
            byte[] destination
    ) throws IOException {
        Objects.requireNonNull(message, "message must not be null");
        Objects.requireNonNull(layout, "layout must not be null");
        Objects.requireNonNull(destination, "destination must not be null");
        if (destination.length < layout.prefixLength()) {
            throw new IllegalArgumentException(
                    "Destination buffer length (" + destination.length
                            + ") is smaller than prefixLength (" + layout.prefixLength() + ")"
            );
        }

        CodedOutputStream cos = CodedOutputStream.newInstance(destination, 0, layout.prefixLength());
        writeMetadataPrefix(cos, deliveryTag, message, layout);
        cos.checkNoSpaceLeft();
    }

    public void writePrefix(
            long deliveryTag,
            QueuedMessage message,
            DeliveryFrameLayout layout,
            OutputStream target
    ) throws IOException {
        Objects.requireNonNull(message, "message must not be null");
        Objects.requireNonNull(layout, "layout must not be null");
        Objects.requireNonNull(target, "target must not be null");

        int bufferSize = Math.max(1, Math.min(layout.prefixLength(), STREAM_FALLBACK_BUFFER_BYTES));
        CodedOutputStream cos = CodedOutputStream.newInstance(target, bufferSize);
        writeMetadataPrefix(cos, deliveryTag, message, layout);
        cos.flush();
    }

    private void writeMetadataPrefix(
            CodedOutputStream cos,
            long deliveryTag,
            QueuedMessage message,
            DeliveryFrameLayout layout
    ) throws IOException {
        // 1. BrokerResponse: field 1 (delivery)
        cos.writeTag(DeliveryWireSchema.RESPONSE_DELIVERY_FIELD, WireFormat.WIRETYPE_LENGTH_DELIMITED);
        cos.writeUInt32NoTag(layout.deliverySize());

        // 2. MessageDelivery fields
        if (deliveryTag != 0) {
            cos.writeInt64(DeliveryWireSchema.DELIVERY_TAG_FIELD, deliveryTag);
        }
        if (message.isRedelivered()) {
            cos.writeBool(DeliveryWireSchema.DELIVERY_REDELIVERED_FIELD, true);
        }
        if (message.getDeliveryAttempt() != 0) {
            cos.writeInt32(DeliveryWireSchema.DELIVERY_ATTEMPT_FIELD, message.getDeliveryAttempt());
        }
        cos.writeTag(DeliveryWireSchema.DELIVERY_MESSAGE_FIELD, WireFormat.WIRETYPE_LENGTH_DELIMITED);
        cos.writeUInt32NoTag(layout.messageSize());

        // 3. Message fields (payload tag & length placed at the end of prefix)
        if (message.getMessageId() != 0) {
            cos.writeInt64(DeliveryWireSchema.MESSAGE_ID_FIELD, message.getMessageId());
        }
        if (DeliveryWireSchema.isNotEmpty(message.getRoutingKey())) {
            cos.writeString(DeliveryWireSchema.MESSAGE_ROUTING_KEY_FIELD, message.getRoutingKey());
        }
        writeHeaders(cos, message.getHeaders());
        if (message.getCreatedAt() != 0) {
            cos.writeInt64(DeliveryWireSchema.MESSAGE_TIMESTAMP_FIELD, message.getCreatedAt());
        }
        if (layout.payloadSize() > 0) {
            cos.writeTag(DeliveryWireSchema.MESSAGE_PAYLOAD_FIELD, WireFormat.WIRETYPE_LENGTH_DELIMITED);
            cos.writeUInt32NoTag(layout.payloadSize());
        }
    }

    private void writeHeaders(CodedOutputStream cos, Map<String, String> headers) throws IOException {
        if (headers == null || headers.isEmpty()) {
            return;
        }
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            int entrySize = DeliveryWireSchema.computeHeaderEntryContentSize(entry.getKey(), entry.getValue());
            cos.writeTag(DeliveryWireSchema.MESSAGE_HEADERS_FIELD, WireFormat.WIRETYPE_LENGTH_DELIMITED);
            cos.writeUInt32NoTag(entrySize);
            if (DeliveryWireSchema.isNotEmpty(entry.getKey())) {
                cos.writeString(DeliveryWireSchema.HEADER_KEY_FIELD, entry.getKey());
            }
            if (DeliveryWireSchema.isNotEmpty(entry.getValue())) {
                cos.writeString(DeliveryWireSchema.HEADER_VALUE_FIELD, entry.getValue());
            }
        }
    }
}
