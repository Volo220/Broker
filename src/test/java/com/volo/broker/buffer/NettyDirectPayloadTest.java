package com.volo.broker.buffer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class NettyDirectPayloadTest {

    @Test
    void directPayload_shouldDelegateRefCountingAndTriggerZeroRefCallback() {
        ByteBuf buf = Unpooled.directBuffer(16);
        buf.writeBytes("direct-data".getBytes(StandardCharsets.UTF_8));
        AtomicBoolean zeroRefInvoked = new AtomicBoolean(false);

        NettyDirectPayload payload = new NettyDirectPayload(buf, () -> zeroRefInvoked.set(true));

        assertThat(payload.isReferenceCounted()).isTrue();
        assertThat(payload.refCnt()).isEqualTo(1);
        assertThat(payload.size()).isEqualTo(11);

        payload.retain();
        assertThat(payload.refCnt()).isEqualTo(2);

        boolean released1 = payload.release();
        assertThat(released1).isFalse();
        assertThat(zeroRefInvoked.get()).isFalse();

        boolean released2 = payload.release();
        assertThat(released2).isTrue();
        assertThat(zeroRefInvoked.get()).isTrue();
    }

    @Test
    void directPayload_shouldReadAndWriteCorrectly() throws IOException {
        byte[] raw = "payload-content-test".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(raw.length);
        buf.writeBytes(raw);

        NettyDirectPayload payload = new NettyDirectPayload(buf);

        assertThat(payload.toByteArray()).isEqualTo(raw);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        payload.writeTo(out);
        assertThat(out.toByteArray()).isEqualTo(raw);

        ByteBuffer dst = ByteBuffer.allocate(raw.length);
        payload.writeTo(dst);
        assertThat(dst.array()).isEqualTo(raw);

        payload.release();
    }

    @Test
    void equalityWithByteArrayPayload() {
        byte[] raw = "symmetric-payload".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(raw.length);
        buf.writeBytes(raw);

        NettyDirectPayload directPayload = new NettyDirectPayload(buf);
        ByteArrayPayload heapPayload = new ByteArrayPayload(raw);

        assertThat(directPayload).isEqualTo(heapPayload);
        assertThat(heapPayload).isEqualTo(directPayload);
        assertThat(directPayload.hashCode()).isEqualTo(heapPayload.hashCode());

        directPayload.release();
    }

    @Test
    void writeToByteBuffer_shouldWriteExactPayloadSizeWhenDestinationHasTrailingCapacity() {
        byte[] raw = "payload-before-crc".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(raw.length);
        buf.writeBytes(raw);
        NettyDirectPayload payload = new NettyDirectPayload(buf);

        // Simulate DataRecordCodec: header bytes already written + 4 trailing bytes reserved for CRC
        ByteBuffer dst = ByteBuffer.allocate(4 + raw.length + 4);
        dst.putInt(0x11223344);
        try {
            payload.writeTo(dst);
            assertThat(dst.position()).isEqualTo(4 + raw.length);
            assertThat(dst.remaining()).isEqualTo(4);
            dst.putInt(0x55667788);
            assertThat(dst.remaining()).isZero();
        } finally {
            payload.release();
        }

        byte[] writtenPayload = new byte[raw.length];
        dst.position(4);
        dst.get(writtenPayload);
        assertThat(writtenPayload).isEqualTo(raw);
    }

    @Test
    void writeToByteBuffer_shouldThrowBufferOverflowWhenDestinationTooSmall() {
        byte[] raw = "too-large-for-dst".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(raw.length);
        buf.writeBytes(raw);
        NettyDirectPayload payload = new NettyDirectPayload(buf);

        ByteBuffer smallDst = ByteBuffer.allocate(raw.length - 1);
        try {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> payload.writeTo(smallDst))
                    .isInstanceOf(java.nio.BufferOverflowException.class);
        } finally {
            payload.release();
        }
    }

    @Test
    void equals_shouldReturnFalseForDifferentSizesEvenWithMatchingPrefix() {
        ByteBuf shortBuf = Unpooled.directBuffer(3);
        shortBuf.writeBytes("abc".getBytes(StandardCharsets.UTF_8));
        ByteBuf longBuf = Unpooled.directBuffer(6);
        longBuf.writeBytes("abcdef".getBytes(StandardCharsets.UTF_8));

        NettyDirectPayload shortPayload = new NettyDirectPayload(shortBuf);
        NettyDirectPayload longPayload = new NettyDirectPayload(longBuf);

        try {
            assertThat(shortPayload).isNotEqualTo(longPayload);
            assertThat(longPayload).isNotEqualTo(shortPayload);
        } finally {
            shortPayload.release();
            longPayload.release();
        }
    }

    @Test
    void nonZeroReaderIndex_shouldBeRespectedAcrossAllReadAndComparisonMethods() throws IOException {
        byte[] prefix = "SKIP-".getBytes(StandardCharsets.UTF_8);
        byte[] expected = "actual-payload-data".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(prefix.length + expected.length);
        buf.writeBytes(prefix);
        buf.writeBytes(expected);
        buf.skipBytes(prefix.length); // readerIndex() == 5

        NettyDirectPayload directPayload = new NettyDirectPayload(buf);
        ByteArrayPayload heapPayload = new ByteArrayPayload(expected);

        try {
            assertThat(directPayload.size()).isEqualTo(expected.length);
            assertThat(directPayload.toByteArray()).isEqualTo(expected);

            ByteBuffer ro = directPayload.asReadOnlyByteBuffer();
            byte[] fromRo = new byte[ro.remaining()];
            ro.get(fromRo);
            assertThat(fromRo).isEqualTo(expected);

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            directPayload.writeTo(out);
            assertThat(out.toByteArray()).isEqualTo(expected);

            ByteBuffer dst = ByteBuffer.allocate(expected.length);
            directPayload.writeTo(dst);
            assertThat(dst.array()).isEqualTo(expected);

            assertThat(directPayload).isEqualTo(heapPayload);
            assertThat(heapPayload).isEqualTo(directPayload);
            assertThat(directPayload.hashCode()).isEqualTo(heapPayload.hashCode());
        } finally {
            directPayload.release();
        }
    }

    @Test
    void largePayload_shouldHaveEqualsAndHashCodeParityWithByteArrayPayload() {
        byte[] raw = new byte[20_000];
        for (int i = 0; i < raw.length; i++) {
            raw[i] = (byte) (i * 31 + 7);
        }
        ByteBuf buf = Unpooled.directBuffer(raw.length);
        buf.writeBytes(raw);
        NettyDirectPayload direct = new NettyDirectPayload(buf);
        ByteArrayPayload heap = new ByteArrayPayload(raw);

        try {
            assertThat(direct).isEqualTo(heap);
            assertThat(heap).isEqualTo(direct);
            assertThat(direct.hashCode()).isEqualTo(heap.hashCode());
        } finally {
            direct.release();
        }
    }

    @Test
    void writeToAndHashCode_shouldBorrowAndReleaseFromScratchPool() throws IOException {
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

        byte[] raw = "pooled-direct-payload-test".getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.directBuffer(raw.length);
        buf.writeBytes(raw);
        NettyDirectPayload payload = new NettyDirectPayload(buf, null, countingPool);

        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            payload.writeTo(out);
            assertThat(out.toByteArray()).isEqualTo(raw);
            assertThat(acquires.get()).isEqualTo(1);
            assertThat(releases.get()).isEqualTo(1);

            int hash = payload.hashCode();
            assertThat(hash).isEqualTo(new ByteArrayPayload(raw).hashCode());
            assertThat(acquires.get()).isEqualTo(2);
            assertThat(releases.get()).isEqualTo(2);

            java.io.OutputStream failing = new java.io.OutputStream() {
                @Override public void write(int b) throws IOException { throw new IOException("fail"); }
                @Override public void write(byte[] b, int off, int len) throws IOException { throw new IOException("fail"); }
            };
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> payload.writeTo(failing))
                    .isInstanceOf(IOException.class);
            assertThat(acquires.get()).isEqualTo(3);
            assertThat(releases.get()).isEqualTo(3);
        } finally {
            payload.release();
        }
    }
}
