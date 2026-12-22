package com.volo.broker.buffer;

/**
 * Reusable pool of fixed-size {@code byte[]} scratch/transfer buffers to eliminate
 * repetitive heap allocations on hot I/O and serialization paths.
 */
public interface ByteArrayPool {

    /**
     * Borrows a buffer from the pool, allocating a new one only if the pool is empty.
     * Callers must return it via {@link #release(byte[])} in a {@code finally} block.
     */
    byte[] acquire();

    /**
     * Returns a previously acquired buffer to the pool.
     * Null buffers, mismatched lengths, or overflow beyond capacity are discarded for GC.
     */
    void release(byte[] buffer);

    int bufferSizeBytes();

    int capacity();

    int pooledBuffers();
}
