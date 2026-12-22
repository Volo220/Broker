package com.volo.broker.buffer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Off-heap {@link Payload} implementation backed by a Netty {@link ByteBuf}.
 */
public final class NettyDirectPayload implements Payload {

    private static final int DEFAULT_SCRATCH_CAP_BYTES = 32 * 1024;
    private static final int HASH_CHUNK_BYTES = 4096;

    private final ByteBuf buf;
    private final int offset;
    private final int size;
    private final @Nullable Runnable onZeroRef;
    private final @Nullable ByteArrayPool scratchPool;

    public NettyDirectPayload(ByteBuf buf) {
        this(buf, null, null);
    }

    public NettyDirectPayload(ByteBuf buf, @Nullable Runnable onZeroRef) {
        this(buf, onZeroRef, null);
    }

    public NettyDirectPayload(
            ByteBuf buf,
            @Nullable Runnable onZeroRef,
            @Nullable ByteArrayPool scratchPool
    ) {
        this.buf = Objects.requireNonNull(buf, "buf must not be null");
        this.offset = buf.readerIndex();
        this.size = buf.readableBytes();
        this.onZeroRef = onZeroRef;
        this.scratchPool = scratchPool;
    }

    public ByteBuf byteBuf() {
        return buf;
    }

    @Override
    public int size() {
        return size;
    }

    @Override
    public byte[] toByteArray() {
        byte[] bytes = new byte[size];
        buf.getBytes(offset, bytes);
        return bytes;
    }

    @Override
    public ByteBuffer asReadOnlyByteBuffer() {
        return buf.nioBuffer(offset, size).asReadOnlyBuffer();
    }

    @Override
    public void writeTo(OutputStream out) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        if (size == 0) {
            return;
        }
        if (scratchPool != null) {
            byte[] pooled = scratchPool.acquire();
            try {
                writeChunks(out, pooled);
            } finally {
                scratchPool.release(pooled);
            }
            return;
        }
        writeChunks(out, new byte[Math.min(size, DEFAULT_SCRATCH_CAP_BYTES)]);
    }

    @Override
    public void writeTo(OutputStream out, byte[] scratch) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        if (size == 0) {
            return;
        }
        if (scratch == null || scratch.length == 0) {
            writeTo(out);
            return;
        }
        writeChunks(out, scratch);
    }

    private void writeChunks(OutputStream out, byte[] buffer) throws IOException {
        for (int pos = 0; pos < size; ) {
            int chunk = Math.min(buffer.length, size - pos);
            buf.getBytes(offset + pos, buffer, 0, chunk);
            out.write(buffer, 0, chunk);
            pos += chunk;
        }
    }

    @Override
    public void writeTo(ByteBuffer buffer) {
        Objects.requireNonNull(buffer, "buffer must not be null");
        if (size == 0) {
            return;
        }
        if (buffer.remaining() < size) {
            throw new BufferOverflowException();
        }
        int originalLimit = buffer.limit();
        buffer.limit(buffer.position() + size);
        try {
            buf.getBytes(offset, buffer);
        } finally {
            buffer.limit(originalLimit);
        }
    }

    @Override
    public Payload retain() {
        buf.retain();
        return this;
    }

    @Override
    public boolean release() {
        boolean deallocated = buf.release();
        if (deallocated && onZeroRef != null) {
            onZeroRef.run();
        }
        return deallocated;
    }

    @Override
    public int refCnt() {
        return buf.refCnt();
    }

    @Override
    public boolean isReferenceCounted() {
        return true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o instanceof NettyDirectPayload other) {
            return this.size == other.size
                    && ByteBufUtil.equals(this.buf, this.offset, other.buf, other.offset, size);
        }
        if (o instanceof Payload other) {
            if (this.size != other.size()) return false;
            return this.asReadOnlyByteBuffer().equals(other.asReadOnlyByteBuffer());
        }
        return false;
    }

    @Override
    public int hashCode() {
        if (size == 0) {
            return 1;
        }
        if (scratchPool != null) {
            byte[] pooled = scratchPool.acquire();
            try {
                return computeChunkedHash(pooled);
            } finally {
                scratchPool.release(pooled);
            }
        }
        return computeChunkedHash(new byte[Math.min(size, HASH_CHUNK_BYTES)]);
    }

    private int computeChunkedHash(byte[] chunkBuf) {
        int result = 1;
        for (int pos = 0; pos < size; ) {
            int chunk = Math.min(chunkBuf.length, size - pos);
            buf.getBytes(offset + pos, chunkBuf, 0, chunk);
            for (int i = 0; i < chunk; i++) {
                result = 31 * result + chunkBuf[i];
            }
            pos += chunk;
        }
        return result;
    }

    @Override
    public String toString() {
        return "NettyDirectPayload[size=" + size + ", refCnt=" + refCnt() + "]";
    }
}
