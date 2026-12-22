package com.volo.broker.transport.grpc.codec.outbound;

import com.custombroker.grpc.BrokerResponse;
import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.BoundedByteArrayPool;
import com.volo.broker.buffer.ByteArrayPool;
import com.volo.broker.buffer.NettyDirectPayload;
import com.volo.broker.buffer.Payload;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeliveryEncodingStreamTest {

    private DeliveryFrameLayoutCalculator layoutCalculator;
    private DeliveryFramePrefixEncoder encoder;
    private CountingTransferBufferPool pool;

    @BeforeEach
    void setUp() {
        layoutCalculator = new DeliveryFrameLayoutCalculator();
        encoder = new DeliveryFramePrefixEncoder();
        pool = new CountingTransferBufferPool(new BoundedByteArrayPool(4096, 4));
    }

    @Test
    @DisplayName("drainTo writes full valid BrokerResponse parseable by Protobuf")
    void drainTo_shouldWriteFullValidProtobufResponse() throws IOException {
        long deliveryTag = 99L;
        byte[] payloadBytes = "drain-to-payload-test-content".getBytes(StandardCharsets.UTF_8);
        QueuedMessage message = new QueuedMessage(
                555L,
                Payload.of(payloadBytes),
                Map.of("header-k", "header-v"),
                "drain.test.queue",
                1700000010000L,
                true,
                2
        );

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(deliveryTag, message, layoutCalculator, encoder, pool)) {
            assertThat(pool.acquireCount.get()).isZero();
            assertThat(stream.available()).isPositive();

            int written = stream.drainTo(baos);
            assertThat(written).isEqualTo(baos.size());
            assertThat(stream.available()).isZero();
            // Buffer is released immediately at end of drainTo, before close()
            assertThat(pool.acquireCount.get()).isEqualTo(1);
            assertThat(pool.releaseCount.get()).isEqualTo(1);
            assertThat(pool.pooledBuffers()).isEqualTo(1);
        }

        BrokerResponse response = BrokerResponse.parseFrom(baos.toByteArray());
        assertThat(response.hasDelivery()).isTrue();
        assertThat(response.getDelivery().getDeliveryTag()).isEqualTo(deliveryTag);
        assertThat(response.getDelivery().getRedelivered()).isTrue();
        assertThat(response.getDelivery().getDeliveryAttempt()).isEqualTo(2);

        com.custombroker.grpc.Message msg = response.getDelivery().getMessage();
        assertThat(msg.getId()).isEqualTo(555L);
        assertThat(msg.getRoutingKey()).isEqualTo("drain.test.queue");
        assertThat(msg.getTimestamp()).isEqualTo(1700000010000L);
        assertThat(msg.getHeadersMap()).containsEntry("header-k", "header-v");
        assertThat(msg.getPayload().toByteArray()).isEqualTo(payloadBytes);
    }

    @Test
    @DisplayName("drainTo streams multi-chunk off-heap NettyDirectPayload and manages refCnt safely")
    void drainTo_shouldStreamMultiChunkOffHeapPayload() throws IOException {
        byte[] raw = new byte[20_000];
        for (int i = 0; i < raw.length; i++) {
            raw[i] = (byte) (i * 31 + 7);
        }
        ByteBuf directBuf = Unpooled.directBuffer(raw.length);
        directBuf.writeBytes(raw);
        NettyDirectPayload directPayload = new NettyDirectPayload(directBuf);

        QueuedMessage message = new QueuedMessage(
                888L,
                directPayload,
                Map.of("content-type", "application/octet-stream"),
                "binary.events",
                1700000050000L,
                false,
                0
        );

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(12L, message, layoutCalculator, encoder, pool)) {
            assertThat(directPayload.refCnt()).isEqualTo(2);
            assertThat(pool.acquireCount.get()).isZero();

            int written = stream.drainTo(baos);
            assertThat(written).isEqualTo(baos.size());
            assertThat(pool.acquireCount.get()).isEqualTo(1);
            assertThat(pool.releaseCount.get()).isEqualTo(1);
        }
        assertThat(directPayload.refCnt()).isEqualTo(1);
        directPayload.release();

        BrokerResponse response = BrokerResponse.parseFrom(baos.toByteArray());
        assertThat(response.getDelivery().getDeliveryTag()).isEqualTo(12L);
        assertThat(response.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(raw);
    }

    @Test
    @DisplayName("drainTo handles headers larger than transfer buffer for both heap and off-heap payloads")
    void drainTo_shouldHandleLargeHeadersExceedingTransferBuffer() throws IOException {
        Map<String, String> largeHeaders = new LinkedHashMap<>();
        String value = "x".repeat(1024);
        for (int i = 0; i < 20; i++) {
            largeHeaders.put("hdr-" + i, value);
        }

        // Case 1: heap payload + large headers (> 4096 buffer) -> pool is not needed at all
        byte[] heapBytes = "heap-payload".getBytes(StandardCharsets.UTF_8);
        QueuedMessage heapMsg = new QueuedMessage(1L, Payload.of(heapBytes), largeHeaders, "rk.heap", 10L, false, 0);
        ByteArrayOutputStream heapOut = new ByteArrayOutputStream();
        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(1L, heapMsg, layoutCalculator, encoder, pool)) {
            int written = stream.drainTo(heapOut);
            assertThat(written).isEqualTo(heapOut.size());
            assertThat(pool.acquireCount.get()).isZero();
        }
        BrokerResponse heapParsed = BrokerResponse.parseFrom(heapOut.toByteArray());
        assertThat(heapParsed.getDelivery().getMessage().getHeadersMap()).hasSize(20);
        assertThat(heapParsed.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(heapBytes);

        // Case 2: off-heap payload + large headers (> 4096 buffer) -> uses pool for payload chunks only
        byte[] directBytes = "offheap-payload-after-large-headers".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(directBytes.length);
        buf.writeBytes(directBytes);
        NettyDirectPayload directPayload = new NettyDirectPayload(buf);
        QueuedMessage directMsg = new QueuedMessage(2L, directPayload, largeHeaders, "rk.direct", 20L, true, 1);

        ByteArrayOutputStream directOut = new ByteArrayOutputStream();
        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(2L, directMsg, layoutCalculator, encoder, pool)) {
            int written = stream.drainTo(directOut);
            assertThat(written).isEqualTo(directOut.size());
            assertThat(pool.acquireCount.get()).isEqualTo(1);
            assertThat(pool.releaseCount.get()).isEqualTo(1);
        }
        directPayload.release();

        BrokerResponse directParsed = BrokerResponse.parseFrom(directOut.toByteArray());
        assertThat(directParsed.getDelivery().getMessage().getHeadersMap()).hasSize(20);
        assertThat(directParsed.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(directBytes);
    }

    @Test
    @DisplayName("drainTo always releases transfer buffer back to pool even when target OutputStream throws")
    void drainTo_shouldReleaseTransferBufferOnIOException() {
        QueuedMessage message = new QueuedMessage(
                10L,
                Payload.of("fail-payload".getBytes(StandardCharsets.UTF_8)),
                Map.of("k", "v"),
                "rk.fail",
                100L,
                false,
                0
        );

        OutputStream failingOut = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("simulated write failure");
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                throw new IOException("simulated write failure");
            }
        };

        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(1L, message, layoutCalculator, encoder, pool)) {
            assertThatThrownBy(() -> stream.drainTo(failingOut))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("simulated write failure");
            assertThat(pool.acquireCount.get()).isEqualTo(1);
            assertThat(pool.releaseCount.get()).isEqualTo(1);
            assertThat(pool.pooledBuffers()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("read() and read(byte[], int, int) produce identical bytes to drainTo without touching pool")
    void fallbackRead_shouldProduceIdenticalBytesToDrainTo() throws IOException {
        long deliveryTag = 123L;
        byte[] payloadBytes = "streaming-fallback-read-payload".getBytes(StandardCharsets.UTF_8);
        QueuedMessage message = new QueuedMessage(
                777L,
                Payload.of(payloadBytes),
                Map.of("k1", "v1", "k2", "v2"),
                "orders.rk",
                1700000020000L,
                false,
                0
        );

        byte[] expectedBytes;
        try (DeliveryEncodingStream drainStream = new DeliveryEncodingStream(deliveryTag, message, layoutCalculator, encoder, pool)) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            drainStream.drainTo(baos);
            expectedBytes = baos.toByteArray();
        }
        int acquiresBeforeRead = pool.acquireCount.get();

        ByteArrayOutputStream chunkedBaos = new ByteArrayOutputStream();
        try (DeliveryEncodingStream readStream = new DeliveryEncodingStream(deliveryTag, message, layoutCalculator, encoder, pool)) {
            byte[] chunk = new byte[16];
            int n;
            while ((n = readStream.read(chunk, 0, chunk.length)) != -1) {
                chunkedBaos.write(chunk, 0, n);
            }
        }
        assertThat(chunkedBaos.toByteArray()).isEqualTo(expectedBytes);

        ByteArrayOutputStream byteBaos = new ByteArrayOutputStream();
        try (DeliveryEncodingStream byteStream = new DeliveryEncodingStream(deliveryTag, message, layoutCalculator, encoder, pool)) {
            int b;
            while ((b = byteStream.read()) != -1) {
                byteBaos.write(b);
            }
        }
        assertThat(byteBaos.toByteArray()).isEqualTo(expectedBytes);
        assertThat(pool.acquireCount.get()).isEqualTo(acquiresBeforeRead);
    }

    @Test
    @DisplayName("mixed mode: partial read() followed by drainTo() produces valid complete BrokerResponse")
    void mixedReadThenDrainTo_shouldProduceCompleteValidResponse() throws IOException {
        byte[] payloadBytes = "mixed-mode-payload-bytes-0123456789".getBytes(StandardCharsets.UTF_8);
        QueuedMessage message = new QueuedMessage(
                321L,
                Payload.of(payloadBytes),
                Map.of("env", "test"),
                "mixed.rk",
                1700000030000L,
                false,
                0
        );

        // Partial read inside prefix, then drainTo
        ByteArrayOutputStream out1 = new ByteArrayOutputStream();
        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(5L, message, layoutCalculator, encoder, pool)) {
            int total = stream.available();
            byte[] head = new byte[5];
            int r = stream.read(head, 0, head.length);
            out1.write(head, 0, r);
            int drained = stream.drainTo(out1);
            assertThat(r + drained).isEqualTo(total);
            assertThat(stream.available()).isZero();
        }
        BrokerResponse parsed1 = BrokerResponse.parseFrom(out1.toByteArray());
        assertThat(parsed1.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(payloadBytes);

        // Partial read past prefix into payload, then drainTo
        ByteArrayOutputStream out2 = new ByteArrayOutputStream();
        try (DeliveryEncodingStream stream = new DeliveryEncodingStream(5L, message, layoutCalculator, encoder, pool)) {
            int total = stream.available();
            byte[] head = new byte[total - 10];
            int r = stream.read(head, 0, head.length);
            out2.write(head, 0, r);
            int drained = stream.drainTo(out2);
            assertThat(r + drained).isEqualTo(total);
            assertThat(stream.available()).isZero();
        }
        BrokerResponse parsed2 = BrokerResponse.parseFrom(out2.toByteArray());
        assertThat(parsed2.getDelivery().getMessage().getPayload().toByteArray()).isEqualTo(payloadBytes);
    }

    @Test
    @DisplayName("Lifecycle: retains on construction and releases on close (idempotent)")
    void lifecycle_shouldRetainOnConstructAndReleaseOnClose() {
        AtomicInteger refCount = new AtomicInteger(1);
        Payload trackingPayload = new Payload() {
            @Override
            public int size() {
                return 10;
            }

            @Override
            public byte[] toByteArray() {
                return new byte[10];
            }

            @Override
            public java.nio.ByteBuffer asReadOnlyByteBuffer() {
                return java.nio.ByteBuffer.wrap(new byte[10]);
            }

            @Override
            public void writeTo(OutputStream out) throws IOException {
                out.write(new byte[10]);
            }

            @Override
            public void writeTo(java.nio.ByteBuffer buffer) {
                buffer.put(new byte[10]);
            }

            @Override
            public Payload retain() {
                refCount.incrementAndGet();
                return this;
            }

            @Override
            public boolean release() {
                return refCount.decrementAndGet() == 0;
            }

            @Override
            public int refCnt() {
                return refCount.get();
            }
        };

        QueuedMessage message = new QueuedMessage(
                1L,
                trackingPayload,
                Map.of(),
                "test",
                100L,
                false,
                0
        );

        DeliveryEncodingStream stream = new DeliveryEncodingStream(1L, message, layoutCalculator, encoder, pool);
        assertThat(refCount.get()).isEqualTo(2);
        assertThat(pool.acquireCount.get()).isZero();

        stream.close();
        assertThat(refCount.get()).isEqualTo(1);

        stream.close();
        assertThat(refCount.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("Throws IOException when reading or draining a closed stream")
    void closedStream_shouldThrowOnReadOrDrain() {
        QueuedMessage message = new QueuedMessage(
                1L,
                Payload.of(new byte[20]),
                Map.of(),
                "test",
                100L,
                false,
                0
        );

        DeliveryEncodingStream stream = new DeliveryEncodingStream(1L, message, layoutCalculator, encoder, pool);
        stream.close();

        assertThat(stream.available()).isZero();
        assertThatThrownBy(stream::read).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> stream.read(new byte[10])).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> stream.drainTo(new ByteArrayOutputStream())).isInstanceOf(IOException.class);
    }

    private static final class CountingTransferBufferPool implements ByteArrayPool {
        private final ByteArrayPool delegate;
        private final AtomicInteger acquireCount = new AtomicInteger();
        private final AtomicInteger releaseCount = new AtomicInteger();

        private CountingTransferBufferPool(ByteArrayPool delegate) {
            this.delegate = delegate;
        }

        @Override
        public byte[] acquire() {
            acquireCount.incrementAndGet();
            return delegate.acquire();
        }

        @Override
        public void release(byte[] buffer) {
            releaseCount.incrementAndGet();
            delegate.release(buffer);
        }

        @Override
        public int bufferSizeBytes() {
            return delegate.bufferSizeBytes();
        }

        @Override
        public int capacity() {
            return delegate.capacity();
        }

        @Override
        public int pooledBuffers() {
            return delegate.pooledBuffers();
        }
    }
}
