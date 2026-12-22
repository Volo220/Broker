package com.volo.broker.buffer;

import java.util.concurrent.ArrayBlockingQueue;

/**
 * Bounded, zero-node-allocation {@link ByteArrayPool} backed by a pre-allocated {@link ArrayBlockingQueue}.
 * Safe for Java 21+ Virtual Threads without requiring {@code --add-opens} or {@code Unsafe}.
 */
public class BoundedByteArrayPool implements ByteArrayPool {

    public static final int DEFAULT_BUFFER_SIZE_BYTES = 16 * 1024;

    private final int bufferSizeBytes;
    private final int capacity;
    private final ArrayBlockingQueue<byte[]> queue;

    public BoundedByteArrayPool() {
        this(DEFAULT_BUFFER_SIZE_BYTES, defaultCapacity());
    }

    public BoundedByteArrayPool(int bufferSizeBytes, int requestedCapacity) {
        this.bufferSizeBytes = bufferSizeBytes > 0 ? bufferSizeBytes : DEFAULT_BUFFER_SIZE_BYTES;
        this.capacity = requestedCapacity > 0 ? requestedCapacity : defaultCapacity();
        this.queue = new ArrayBlockingQueue<>(this.capacity);
    }

    public static int defaultCapacity() {
        return Math.max(8, Runtime.getRuntime().availableProcessors() * 2);
    }

    @Override
    public byte[] acquire() {
        byte[] buffer = queue.poll();
        return buffer != null ? buffer : new byte[bufferSizeBytes];
    }

    @Override
    public void release(byte[] buffer) {
        if (buffer == null || buffer.length != bufferSizeBytes) {
            return;
        }
        queue.offer(buffer);
    }

    @Override
    public int bufferSizeBytes() {
        return bufferSizeBytes;
    }

    @Override
    public int capacity() {
        return capacity;
    }

    @Override
    public int pooledBuffers() {
        return queue.size();
    }
}
