package com.volo.broker.config;

import com.custombroker.grpc.BrokerResponse;
import com.volo.broker.broker.message.MessageDelivery;
import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.BoundedByteArrayPool;
import com.volo.broker.buffer.NettyDirectPayload;
import com.volo.broker.buffer.Payload;
import com.volo.broker.transport.grpc.codec.outbound.ConsumerFrame;
import com.volo.broker.transport.grpc.codec.outbound.ConsumerResponseMarshaller;
import com.volo.broker.transport.grpc.codec.outbound.DeliveryEncodingStream;
import com.volo.broker.transport.grpc.codec.outbound.DeliveryFrameLayoutCalculator;
import com.volo.broker.transport.grpc.codec.outbound.DeliveryFramePrefixEncoder;
import io.grpc.Drainable;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class GrpcOutboundPropertiesTest {

    private final DeliveryFrameLayoutCalculator layoutCalculator = new DeliveryFrameLayoutCalculator();
    private final DeliveryFramePrefixEncoder encoder = new DeliveryFramePrefixEncoder();
    private final GrpcOutboundConfig config = new GrpcOutboundConfig();

    @Test
    @DisplayName("defaults and invalid values sanitize cleanly across all nested records")
    void constructor_shouldSanitizeDefaultsAndInvalidValues() {
        GrpcOutboundProperties nullAll = new GrpcOutboundProperties(-1, null, null);
        assertThat(nullAll.largePayloadThresholdBytes())
                .isEqualTo(GrpcOutboundProperties.DEFAULT_LARGE_PAYLOAD_THRESHOLD_BYTES);
        assertThat(nullAll.transferBuffer().bufferSizeBytes())
                .isEqualTo(BoundedByteArrayPool.DEFAULT_BUFFER_SIZE_BYTES);
        assertThat(nullAll.transferBuffer().maxBuffers()).isZero();
        assertThat(nullAll.largeTransferBuffer().bufferSizeBytes())
                .isEqualTo(GrpcOutboundProperties.DEFAULT_LARGE_TRANSFER_BUFFER_BYTES);
        assertThat(nullAll.largeTransferBuffer().maxBuffers()).isZero();

        GrpcOutboundProperties custom = new GrpcOutboundProperties(
                32768,
                new GrpcOutboundProperties.TransferBuffer(16384, -3),
                new GrpcOutboundProperties.LargeTransferBuffer(1024 * 1024, 12)
        );
        assertThat(custom.transferBuffer().maxBuffers()).isZero();
        assertThat(custom.largeTransferBuffer().maxBuffers()).isEqualTo(12);
    }

    @Test
    @DisplayName("consumerResponseMarshaller encodes small and 3 MB off-heap deliveries via DeliveryEncodingStream")
    void config_shouldEncodeSmallAndThreeMegabyteOffHeapDeliveries() throws IOException {
        GrpcOutboundProperties props = new GrpcOutboundProperties(1024, null, null);
        ConsumerResponseMarshaller marshaller = config.consumerResponseMarshaller(props, layoutCalculator, encoder);

        QueuedMessage smallMsg = new QueuedMessage(
                1L, Payload.of("small".getBytes(StandardCharsets.UTF_8)), Map.of(), "rk.small", 1L, false, 0
        );
        ByteArrayOutputStream smallOut = new ByteArrayOutputStream();
        try (InputStream stream = marshaller.stream(new ConsumerFrame.Delivery(MessageDelivery.of(1L, smallMsg)))) {
            assertThat(stream).isInstanceOf(DeliveryEncodingStream.class);
            int written = ((Drainable) stream).drainTo(smallOut);
            assertThat(written).isEqualTo(smallOut.size());
        }
        assertThat(BrokerResponse.parseFrom(smallOut.toByteArray()).getDelivery().getMessage().getPayload().toStringUtf8())
                .isEqualTo("small");

        int size = 3 * 1024 * 1024;
        byte[] raw = new byte[size];
        raw[0] = 0x33;
        raw[size / 2] = 0x55;
        raw[size - 1] = 0x77;

        ByteBuf direct = Unpooled.directBuffer(size);
        direct.writeBytes(raw);
        NettyDirectPayload payload = new NettyDirectPayload(direct);
        QueuedMessage largeMsg = new QueuedMessage(99L, payload, Map.of("k", "v"), "rk.3mb", 1000L, false, 0);

        ByteArrayOutputStream largeOut = new ByteArrayOutputStream(size + 256);
        try (InputStream stream = marshaller.stream(new ConsumerFrame.Delivery(MessageDelivery.of(42L, largeMsg)))) {
            assertThat(stream).isInstanceOf(DeliveryEncodingStream.class);
            int written = ((Drainable) stream).drainTo(largeOut);
            assertThat(written).isEqualTo(largeOut.size());
        } finally {
            payload.release();
        }

        BrokerResponse parsed = BrokerResponse.parseFrom(largeOut.toByteArray());
        assertThat(parsed.getDelivery().getDeliveryTag()).isEqualTo(42L);
        assertThat(parsed.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(raw);
    }
}
