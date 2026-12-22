package com.volo.broker.transport.grpc.codec.outbound;

import com.google.protobuf.CodedOutputStream;

/**
 * Shared Protobuf wire-format field numbers and entry sizing helpers for outbound
 * {@link com.custombroker.grpc.BrokerResponse} delivery frames.
 */
final class DeliveryWireSchema {

    // BrokerResponse
    static final int RESPONSE_DELIVERY_FIELD = 1;

    // MessageDelivery
    static final int DELIVERY_TAG_FIELD = 1;
    static final int DELIVERY_MESSAGE_FIELD = 2;
    static final int DELIVERY_REDELIVERED_FIELD = 3;
    static final int DELIVERY_ATTEMPT_FIELD = 4;

    // Message
    static final int MESSAGE_ID_FIELD = 1;
    static final int MESSAGE_PAYLOAD_FIELD = 2;
    static final int MESSAGE_ROUTING_KEY_FIELD = 3;
    static final int MESSAGE_HEADERS_FIELD = 4;
    static final int MESSAGE_TIMESTAMP_FIELD = 5;

    // Map<String, String> header entry
    static final int HEADER_KEY_FIELD = 1;
    static final int HEADER_VALUE_FIELD = 2;

    private DeliveryWireSchema() {
    }

    static boolean isNotEmpty(String value) {
        return value != null && !value.isEmpty();
    }

    static int computeHeaderEntryContentSize(String key, String value) {
        int size = 0;
        if (isNotEmpty(key)) {
            size += CodedOutputStream.computeStringSize(HEADER_KEY_FIELD, key);
        }
        if (isNotEmpty(value)) {
            size += CodedOutputStream.computeStringSize(HEADER_VALUE_FIELD, value);
        }
        return size;
    }
}
