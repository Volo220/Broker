package com.volo.broker.buffer;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NettyPayloadAllocatorTest {

    @Test
    void allocateFrom_shouldReturnEmptyWhenSizeIsZero() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(256);
        Payload payload = allocator.allocateFrom(new ByteArrayInputStream(new byte[0]), 0);

        assertThat(payload.isEmpty()).isTrue();
        assertThat(payload.isReferenceCounted()).isFalse();
    }

    @Test
    void allocateFrom_shouldAllocateInlineHeapWhenBelowThreshold() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(256);
        byte[] data = "small payload".getBytes(StandardCharsets.UTF_8);

        Payload payload = allocator.allocateFrom(new ByteArrayInputStream(data), data.length);

        assertThat(payload).isInstanceOf(ByteArrayPayload.class);
        assertThat(payload.isReferenceCounted()).isFalse();
        assertThat(payload.toByteArray()).isEqualTo(data);
        assertThat(allocator.usedDirectBytes()).isZero();
        assertThat(allocator.liveBuffers()).isZero();
    }

    @Test
    void allocateFrom_shouldAllocateDirectWhenAboveThreshold() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16);
        byte[] data = "larger payload exceeding inline threshold".getBytes(StandardCharsets.UTF_8);

        Payload payload = allocator.allocateFrom(new ByteArrayInputStream(data), data.length);

        assertThat(payload).isInstanceOf(NettyDirectPayload.class);
        assertThat(payload.isReferenceCounted()).isTrue();
        assertThat(payload.toByteArray()).isEqualTo(data);
        assertThat(allocator.usedDirectBytes()).isEqualTo(data.length);
        assertThat(allocator.liveBuffers()).isEqualTo(1);

        payload.release();
        assertThat(allocator.usedDirectBytes()).isZero();
        assertThat(allocator.liveBuffers()).isZero();
    }

    @Test
    void allocateFrom_shouldThrowEofWhenStreamIsPrematurelyTruncated() {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16);
        byte[] data = "short".getBytes(StandardCharsets.UTF_8);

        assertThatThrownBy(() -> allocator.allocateFrom(new ByteArrayInputStream(data), 100))
                .isInstanceOf(EOFException.class);
        assertThat(allocator.usedDirectBytes()).isZero();
        assertThat(allocator.liveBuffers()).isZero();
    }

    @Test
    void allocateWithWriter_shouldSupportInlineAndDirect() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16);

        // Small via writer
        Payload small = allocator.allocate(5, buf -> buf.put("hello".getBytes(StandardCharsets.UTF_8)));
        assertThat(small).isInstanceOf(ByteArrayPayload.class);
        assertThat(small.toByteArray()).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));

        // Direct via writer
        byte[] largeData = "direct-writer-test-payload".getBytes(StandardCharsets.UTF_8);
        Payload direct = allocator.allocate(largeData.length, buf -> buf.put(largeData));
        assertThat(direct).isInstanceOf(NettyDirectPayload.class);
        assertThat(direct.toByteArray()).isEqualTo(largeData);
        assertThat(allocator.usedDirectBytes()).isEqualTo(largeData.length);

        direct.release();
        assertThat(allocator.usedDirectBytes()).isZero();
    }

    @Test
    void allocateFrom_shouldStreamThreeMegabytesFromChunkedStandardInputStream() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(256, 32 * 1024);
        assertThat(allocator.inboundScratchBytes()).isEqualTo(32 * 1024);

        int size = 3 * 1024 * 1024;
        byte[] raw = new byte[size];
        for (int i = 0; i < size; i += 4093) {
            raw[i] = (byte) (i & 0xFF);
        }
        raw[size - 1] = 0x5E;

        // Wrap in an InputStream that yields small irregular chunks (e.g. 5000 bytes at a time)
        ByteArrayInputStream bais = new ByteArrayInputStream(raw);
        java.io.InputStream chunkedIn = new java.io.FilterInputStream(bais) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                return super.read(b, off, Math.min(len, 5000));
            }
        };

        Payload payload = allocator.allocateFrom(chunkedIn, size);
        try {
            assertThat(payload).isInstanceOf(NettyDirectPayload.class);
            assertThat(payload.size()).isEqualTo(size);
            assertThat(allocator.usedDirectBytes()).isEqualTo(size);
            assertThat(allocator.liveBuffers()).isEqualTo(1);
            assertThat(payload.toByteArray()).isEqualTo(raw);
        } finally {
            payload.release();
        }

        assertThat(allocator.usedDirectBytes()).isZero();
        assertThat(allocator.liveBuffers()).isZero();
    }

    @Test
    void allocateFrom_onNonEventLoopThread_shouldUseProvidedByteArrayPool() throws Exception {
        java.util.concurrent.atomic.AtomicInteger acquires = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger releases = new java.util.concurrent.atomic.AtomicInteger();
        ByteArrayPool delegate = new BoundedByteArrayPool(4096, 2);
        ByteArrayPool countingPool = new ByteArrayPool() {
            @Override public byte[] acquire() { acquires.incrementAndGet(); return delegate.acquire(); }
            @Override public void release(byte[] b) { releases.incrementAndGet(); delegate.release(b); }
            @Override public int bufferSizeBytes() { return delegate.bufferSizeBytes(); }
            @Override public int capacity() { return delegate.capacity(); }
            @Override public int pooledBuffers() { return delegate.pooledBuffers(); }
        };

        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16, countingPool);
        byte[] data = "virtual-thread-pooled-inbound-payload".getBytes(StandardCharsets.UTF_8);

        try (var exec = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            exec.submit(() -> {
                Payload payload = allocator.allocateFrom(new ByteArrayInputStream(data), data.length);
                try {
                    assertThat(acquires.get()).isEqualTo(1);
                    assertThat(releases.get()).isEqualTo(1);
                    assertThat(payload.toByteArray()).isEqualTo(data);
                } finally {
                    payload.release();
                }
                return null;
            }).get();
        }
    }
}
