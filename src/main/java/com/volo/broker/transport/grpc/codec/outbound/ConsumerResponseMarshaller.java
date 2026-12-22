package com.volo.broker.transport.grpc.codec.outbound;

import com.custombroker.grpc.BrokerResponse;
import com.volo.broker.broker.message.MessageDelivery;
import com.volo.broker.buffer.ByteArrayPool;
import io.grpc.MethodDescriptor;
import io.grpc.protobuf.ProtoUtils;

import java.io.InputStream;
import java.util.Objects;

/**
 * gRPC response marshaller for outbound {@link ConsumerFrame}s.
 * Routes message deliveries through {@link DeliveryEncodingStream} using a small or large
 * {@link ByteArrayPool} based on payload size, and delegates standard proto
 * responses to {@link ProtoUtils}.
 */
public class ConsumerResponseMarshaller implements MethodDescriptor.Marshaller<ConsumerFrame> {

    private final DeliveryFrameLayoutCalculator layoutCalculator;
    private final DeliveryFramePrefixEncoder prefixEncoder;
    private final ByteArrayPool smallPool;
    private final ByteArrayPool largePool;
    private final int largePayloadThresholdBytes;
    private final MethodDescriptor.Marshaller<BrokerResponse> protoMarshaller;

    public ConsumerResponseMarshaller(
            DeliveryFrameLayoutCalculator layoutCalculator,
            DeliveryFramePrefixEncoder prefixEncoder,
            ByteArrayPool pool
    ) {
        this(layoutCalculator, prefixEncoder, pool, pool, Integer.MAX_VALUE);
    }

    public ConsumerResponseMarshaller(
            DeliveryFrameLayoutCalculator layoutCalculator,
            DeliveryFramePrefixEncoder prefixEncoder,
            ByteArrayPool smallPool,
            ByteArrayPool largePool,
            int largePayloadThresholdBytes
    ) {
        this.layoutCalculator = Objects.requireNonNull(layoutCalculator, "layoutCalculator must not be null");
        this.prefixEncoder = Objects.requireNonNull(prefixEncoder, "prefixEncoder must not be null");
        this.smallPool = Objects.requireNonNull(smallPool, "smallPool must not be null");
        this.largePool = Objects.requireNonNull(largePool, "largePool must not be null");
        this.largePayloadThresholdBytes = Math.max(0, largePayloadThresholdBytes);
        this.protoMarshaller = ProtoUtils.marshaller(BrokerResponse.getDefaultInstance());
    }

    @Override
    public InputStream stream(ConsumerFrame frame) {
        Objects.requireNonNull(frame, "frame must not be null");
        if (frame instanceof ConsumerFrame.Delivery(MessageDelivery delivery)) {
            ByteArrayPool pool = delivery.message().getPayload().size() < largePayloadThresholdBytes
                    ? smallPool
                    : largePool;
            return new DeliveryEncodingStream(
                    delivery.deliveryTag(),
                    delivery.message(),
                    layoutCalculator,
                    prefixEncoder,
                    pool
            );
        }
        if (frame instanceof ConsumerFrame.Proto proto) {
            return protoMarshaller.stream(proto.response());
        }
        throw new IllegalArgumentException("Unsupported ConsumerFrame type: " + frame.getClass().getName());
    }

    @Override
    public ConsumerFrame parse(InputStream stream) {
        throw new UnsupportedOperationException("Outbound marshaller does not support parse");
    }
}
