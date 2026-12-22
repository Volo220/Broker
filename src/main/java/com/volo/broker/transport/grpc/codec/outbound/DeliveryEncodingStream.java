package com.volo.broker.transport.grpc.codec.outbound;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.ByteArrayPool;
import com.volo.broker.buffer.Payload;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Outbound streaming response encoder for {@link com.custombroker.grpc.BrokerResponse} delivery frames.
 * Computes exact frame sizes lazily without borrowing transfer buffers on construction, and borrows
 * a transfer buffer from {@link ByteArrayPool} only for the synchronous duration of
 * {@link #drainTo(OutputStream)}.
 */
public class DeliveryEncodingStream extends InputStream implements Drainable, KnownLength {

    private final long deliveryTag;
    private final QueuedMessage message;
    private final DeliveryFramePrefixEncoder prefixEncoder;
    private final ByteArrayPool bufferPool;
    private final DeliveryFrameLayout layout;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private byte[] fallbackPrefixBytes;
    private int prefixOffset;
    private ByteBuffer payloadBuffer;
    private boolean payloadDrained;

    public DeliveryEncodingStream(
            long deliveryTag,
            QueuedMessage message,
            DeliveryFrameLayoutCalculator layoutCalculator,
            DeliveryFramePrefixEncoder prefixEncoder,
            ByteArrayPool bufferPool
    ) {
        Objects.requireNonNull(message, "message must not be null");
        Objects.requireNonNull(layoutCalculator, "layoutCalculator must not be null");
        Objects.requireNonNull(prefixEncoder, "prefixEncoder must not be null");
        Objects.requireNonNull(bufferPool, "bufferPool must not be null");

        this.deliveryTag = deliveryTag;
        this.prefixEncoder = prefixEncoder;
        this.bufferPool = bufferPool;
        this.message = message.retain();

        try {
            this.layout = layoutCalculator.measure(deliveryTag, this.message);
        } catch (Throwable t) {
            this.message.release();
            throw t;
        }
        this.payloadDrained = layout.payloadSize() == 0;
    }

    @Override
    public int drainTo(OutputStream target) throws IOException {
        checkNotClosed();
        Objects.requireNonNull(target, "target must not be null");
        if (available() == 0) {
            return 0;
        }

        boolean prefixNeedsBuffer = prefixOffset == 0
                && layout.prefixLength() > 0
                && layout.prefixLength() <= bufferPool.bufferSizeBytes();
        boolean payloadNeedsBuffer = remainingPayload() > 0
                && (payloadBuffer != null || message.getPayload().isReferenceCounted());

        if (!prefixNeedsBuffer && !payloadNeedsBuffer) {
            return drainPrefix(target, null) + drainPayload(target, null);
        }

        byte[] transferBuffer = bufferPool.acquire();
        try {
            return drainPrefix(target, transferBuffer) + drainPayload(target, transferBuffer);
        } finally {
            bufferPool.release(transferBuffer);
        }
    }

    @Override
    public int available() {
        if (closed.get()) {
            return 0;
        }
        return remainingPrefix() + remainingPayload();
    }

    @Override
    public int read() throws IOException {
        checkNotClosed();
        if (remainingPrefix() > 0) {
            return getFallbackPrefixBytes()[prefixOffset++] & 0xFF;
        }
        if (payloadDrained) {
            return -1;
        }
        ByteBuffer buf = getPayloadBuffer();
        if (!buf.hasRemaining()) {
            payloadDrained = true;
            return -1;
        }
        int nextByte = buf.get() & 0xFF;
        if (!buf.hasRemaining()) {
            payloadDrained = true;
        }
        return nextByte;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        Objects.checkFromIndexSize(off, len, b.length);
        if (len == 0) {
            return 0;
        }
        checkNotClosed();
        if (available() == 0) {
            return -1;
        }

        int bytesRead = readPrefixChunk(b, off, len);
        if (bytesRead < len) {
            bytesRead += readPayloadChunk(b, off + bytesRead, len - bytesRead);
        }
        return bytesRead == 0 ? -1 : bytesRead;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        fallbackPrefixBytes = null;
        payloadBuffer = null;
        payloadDrained = true;
        message.release();
    }

    private int remainingPrefix() {
        return layout.prefixLength() - prefixOffset;
    }

    private int remainingPayload() {
        if (payloadDrained) {
            return 0;
        }
        return payloadBuffer == null ? layout.payloadSize() : payloadBuffer.remaining();
    }

    private int drainPrefix(OutputStream target, @Nullable byte[] transferBuffer) throws IOException {
        int remaining = remainingPrefix();
        if (remaining <= 0) {
            return 0;
        }
        if (prefixOffset > 0) {
            target.write(fallbackPrefixBytes, prefixOffset, remaining);
            prefixOffset = layout.prefixLength();
            fallbackPrefixBytes = null;
            return remaining;
        }
        if (transferBuffer != null && remaining <= transferBuffer.length) {
            prefixEncoder.writePrefix(deliveryTag, message, layout, transferBuffer);
            target.write(transferBuffer, 0, remaining);
            prefixOffset = layout.prefixLength();
            return remaining;
        }
        prefixEncoder.writePrefix(deliveryTag, message, layout, target);
        prefixOffset = layout.prefixLength();
        return remaining;
    }

    private int drainPayload(OutputStream target, @Nullable byte[] transferBuffer) throws IOException {
        if (remainingPayload() <= 0) {
            return 0;
        }
        if (payloadBuffer == null) {
            Payload payload = message.getPayload();
            if (payload.isReferenceCounted()) {
                byte[] scratch = Objects.requireNonNull(
                        transferBuffer, "transferBuffer must not be null for reference-counted payload");
                payload.writeTo(target, scratch);
            } else {
                payload.writeTo(target);
            }
            payloadDrained = true;
            return layout.payloadSize();
        }
        byte[] scratch = Objects.requireNonNull(
                transferBuffer, "transferBuffer must not be null when draining buffered payload");
        int remaining = payloadBuffer.remaining();
        while (payloadBuffer.hasRemaining()) {
            int chunk = Math.min(payloadBuffer.remaining(), scratch.length);
            payloadBuffer.get(scratch, 0, chunk);
            target.write(scratch, 0, chunk);
        }
        payloadDrained = true;
        return remaining;
    }

    private int readPrefixChunk(byte[] b, int off, int len) throws IOException {
        int remaining = remainingPrefix();
        if (remaining <= 0) {
            return 0;
        }
        byte[] prefixBytes = getFallbackPrefixBytes();
        int toRead = Math.min(len, remaining);
        System.arraycopy(prefixBytes, prefixOffset, b, off, toRead);
        prefixOffset += toRead;
        return toRead;
    }

    private int readPayloadChunk(byte[] b, int off, int len) {
        if (payloadDrained) {
            return 0;
        }
        ByteBuffer buf = getPayloadBuffer();
        int toRead = Math.min(len, buf.remaining());
        buf.get(b, off, toRead);
        if (!buf.hasRemaining()) {
            payloadDrained = true;
        }
        return toRead;
    }

    private byte[] getFallbackPrefixBytes() throws IOException {
        if (fallbackPrefixBytes == null) {
            byte[] encoded = new byte[layout.prefixLength()];
            prefixEncoder.writePrefix(deliveryTag, message, layout, encoded);
            fallbackPrefixBytes = encoded;
        }
        return fallbackPrefixBytes;
    }

    private ByteBuffer getPayloadBuffer() {
        if (payloadBuffer == null) {
            payloadBuffer = message.getPayload().asReadOnlyByteBuffer();
        }
        return payloadBuffer;
    }

    private void checkNotClosed() throws IOException {
        if (closed.get()) {
            throw new IOException("Stream has already been closed");
        }
    }
}
