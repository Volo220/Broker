package com.volo.broker.persistence.aol.io;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * In-memory {@link AolFile} implementation backed by a byte array in {@link InMemoryAolFileFactory}.
 */
public final class InMemoryAolFile implements AolFile {

    private final Path path;
    private final InMemoryAolFileFactory owner;
    private final AtomicInteger forceCount = new AtomicInteger();
    private final AtomicReference<IOException> nextWriteError = new AtomicReference<>();
    private final AtomicReference<IOException> nextForceError = new AtomicReference<>();
    private volatile byte[] data;
    private volatile boolean closed;

    InMemoryAolFile(Path path, byte[] initialData, InMemoryAolFileFactory owner) {
        this.path = Objects.requireNonNull(path, "path");
        this.data = Objects.requireNonNull(initialData, "initialData");
        this.owner = Objects.requireNonNull(owner, "owner");
    }

    public void failNextWrite(IOException error) {
        nextWriteError.set(Objects.requireNonNull(error, "error"));
    }

    public void failNextForce(IOException error) {
        nextForceError.set(Objects.requireNonNull(error, "error"));
    }

    public int forceCount() {
        return forceCount.get();
    }

    @Override
    public synchronized long write(ByteBuffer src) throws IOException {
        ensureOpen();
        if (!src.hasRemaining()) {
            throw new IllegalArgumentException("data buffer has no remaining bytes");
        }
        throwIfPending(nextWriteError);
        long startPos = data.length;
        int len = src.remaining();
        byte[] next = Arrays.copyOf(data, data.length + len);
        src.get(next, (int) startPos, len);
        publish(next);
        return startPos;
    }

    @Override
    public synchronized long write(ByteBuffer[] srcs) throws IOException {
        ensureOpen();
        int total = 0;
        for (ByteBuffer src : srcs) {
            total += src.remaining();
        }
        if (total <= 0) {
            throw new IllegalArgumentException("source buffers have no remaining bytes");
        }
        throwIfPending(nextWriteError);
        int startPos = data.length;
        byte[] next = Arrays.copyOf(data, startPos + total);
        int offset = startPos;
        for (ByteBuffer src : srcs) {
            int rem = src.remaining();
            src.get(next, offset, rem);
            offset += rem;
        }
        publish(next);
        return startPos;
    }

    @Override
    public ByteBuffer read(long position, int length) throws IOException {
        if (length <= 0) {
            throw new IllegalArgumentException("length must be > 0, got: " + length);
        }
        ByteBuffer buf = ByteBuffer.allocate(length);
        read(position, buf);
        buf.flip();
        return buf;
    }

    @Override
    public void read(long position, ByteBuffer dst) throws IOException {
        ensureOpen();
        if (position < 0) {
            throw new IllegalArgumentException("position must be >= 0, got: " + position);
        }
        byte[] snapshot = data;
        int requested = dst.remaining();
        if (position + requested > snapshot.length) {
            long available = Math.max(0L, snapshot.length - position);
            throw new EOFException("Unexpected end of file in %s at position %d (requested %d bytes, got %d)"
                    .formatted(path, position, requested, available));
        }
        dst.put(snapshot, (int) position, requested);
    }

    @Override
    public long size() {
        return data.length;
    }

    @Override
    public void force() throws IOException {
        ensureOpen();
        throwIfPending(nextForceError);
        forceCount.incrementAndGet();
    }

    @Override
    public synchronized void truncate(long newSize) throws IOException {
        ensureOpen();
        if (newSize < 0) {
            throw new IllegalArgumentException("newSize must be >= 0, got: " + newSize);
        }
        int target = (int) Math.min(newSize, data.length);
        publish(Arrays.copyOf(data, target));
    }

    @Override
    public Path path() {
        return path;
    }

    @Override
    public void close() {
        closed = true;
    }

    private void publish(byte[] next) {
        data = next;
        owner.update(path, next);
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("InMemoryAolFile is closed: " + path);
        }
    }

    private static void throwIfPending(AtomicReference<IOException> ref) throws IOException {
        IOException error = ref.getAndSet(null);
        if (error != null) {
            throw error;
        }
    }
}
