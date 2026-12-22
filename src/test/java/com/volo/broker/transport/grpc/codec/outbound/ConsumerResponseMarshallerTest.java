package com.volo.broker.transport.grpc.codec.outbound;

import com.custombroker.grpc.BrokerResponse;
import com.volo.broker.broker.message.MessageDelivery;
import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.BoundedByteArrayPool;
import com.volo.broker.buffer.ByteArrayPool;
import com.volo.broker.buffer.Payload;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConsumerResponseMarshallerTest {

    private ConsumerResponseMarshaller marshaller;
    private ByteArrayPool pool;
    private DeliveryFrameLayoutCalculator layoutCalculator;
    private DeliveryFramePrefixEncoder encoder;

    @BeforeEach
    void setUp() {
        layoutCalculator = new DeliveryFrameLayoutCalculator();
        encoder = new DeliveryFramePrefixEncoder();
        pool = new BoundedByteArrayPool(4096, 4);
        marshaller = new ConsumerResponseMarshaller(layoutCalculator, encoder, pool);
    }

    @Test
    @DisplayName("stream(ConsumerFrame.Delivery) returns DeliveryEncodingStream that encodes message correctly")
    void stream_deliveryFrame_returnsDeliveryEncodingStream() throws IOException {
        QueuedMessage message = new QueuedMessage(
                123L,
                Payload.of("marshaller-test".getBytes(StandardCharsets.UTF_8)),
                Map.of("k", "v"),
                "rk.test",
                1000L,
                false,
                0
        );
        ConsumerFrame frame = new ConsumerFrame.Delivery(MessageDelivery.of(77L, message));

        InputStream is = marshaller.stream(frame);
        assertThat(is).isInstanceOf(DeliveryEncodingStream.class);

        byte[] allBytes = is.readAllBytes();
        is.close();

        BrokerResponse parsed = BrokerResponse.parseFrom(allBytes);
        assertThat(parsed.hasDelivery()).isTrue();
        assertThat(parsed.getDelivery().getDeliveryTag()).isEqualTo(77L);
        assertThat(parsed.getDelivery().getMessage().getId()).isEqualTo(123L);
        assertThat(parsed.getDelivery().getMessage().getPayload().toStringUtf8()).isEqualTo("marshaller-test");
    }

    @Test
    @DisplayName("stream(ConsumerFrame.Proto) delegates to ProtoUtils marshaller")
    void stream_protoFrame_delegatesToProtoMarshaller() throws IOException {
        BrokerResponse original = BrokerResponse.newBuilder()
                .build();
        ConsumerFrame frame = new ConsumerFrame.Proto(original);

        InputStream is = marshaller.stream(frame);
        BrokerResponse parsed = BrokerResponse.parseFrom(is.readAllBytes());
        is.close();

        assertThat(parsed).isEqualTo(original);
    }

    @Test
    @DisplayName("selects smallPool below threshold and largePool at or above threshold")
    void stream_deliveryFrame_selectsPoolByPayloadSize() throws IOException {
        ByteArrayPool smallPool = new BoundedByteArrayPool(4096, 2);
        ByteArrayPool largePool = new BoundedByteArrayPool(16384, 2);
        ConsumerResponseMarshaller tieredMarshaller =
                new ConsumerResponseMarshaller(layoutCalculator, encoder, smallPool, largePool, 1024);

        QueuedMessage smallMsg = new QueuedMessage(1L, Payload.of(new byte[512]), Map.of(), "rk.s", 1L, false, 0);
        try (InputStream is = tieredMarshaller.stream(new ConsumerFrame.Delivery(MessageDelivery.of(1L, smallMsg)))) {
            ((DeliveryEncodingStream) is).drainTo(new java.io.ByteArrayOutputStream());
        }
        assertThat(smallPool.pooledBuffers()).isEqualTo(1);
        assertThat(largePool.pooledBuffers()).isZero();

        io.netty.buffer.ByteBuf buf = io.netty.buffer.Unpooled.directBuffer(2048);
        buf.writeBytes(new byte[2048]);
        com.volo.broker.buffer.NettyDirectPayload directPayload = new com.volo.broker.buffer.NettyDirectPayload(buf);
        QueuedMessage directLargeMsg = new QueuedMessage(2L, directPayload, Map.of(), "rk.l", 2L, false, 0);
        try (InputStream is = tieredMarshaller.stream(new ConsumerFrame.Delivery(MessageDelivery.of(2L, directLargeMsg)))) {
            ((DeliveryEncodingStream) is).drainTo(new java.io.ByteArrayOutputStream());
        } finally {
            directPayload.release();
        }
        assertThat(largePool.pooledBuffers()).isEqualTo(1);
    }

    @Test
    @DisplayName("parse throws UnsupportedOperationException")
    void parse_throwsUnsupportedOperationException() {
        ByteArrayInputStream bais = new ByteArrayInputStream(new byte[0]);
        assertThatThrownBy(() -> marshaller.parse(bais))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Outbound");
    }
}
