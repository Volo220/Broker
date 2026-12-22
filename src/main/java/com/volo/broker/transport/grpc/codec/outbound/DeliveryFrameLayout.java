package com.volo.broker.transport.grpc.codec.outbound;

/**
 * Immutable wire-size breakdown for an outbound {@link com.custombroker.grpc.BrokerResponse} delivery frame.
 */
public record DeliveryFrameLayout(
        int deliverySize,
        int messageSize,
        int payloadSize,
        int prefixLength,
        int totalStreamSize
) {
    public DeliveryFrameLayout {
        if (deliverySize < 0 || messageSize < 0 || payloadSize < 0 || prefixLength < 0) {
            throw new IllegalArgumentException("Frame sizes must be non-negative");
        }
        if (totalStreamSize != prefixLength + payloadSize) {
            throw new IllegalArgumentException(
                    "totalStreamSize (" + totalStreamSize + ") must equal prefixLength ("
                            + prefixLength + ") + payloadSize (" + payloadSize + ")"
            );
        }
    }
}
