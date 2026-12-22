package com.volo.broker.buffer;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

class BoundedByteArrayPoolTest {

    @Test
    @DisplayName("acquire returns buffer with configured bufferSizeBytes")
    void acquire_shouldReturnBufferWithConfiguredSize() {
        ByteArrayPool pool = new BoundedByteArrayPool(4096, 4);

        byte[] buffer = pool.acquire();

        assertThat(buffer).isNotNull().hasSize(4096);
        assertThat(pool.bufferSizeBytes()).isEqualTo(4096);
        assertThat(pool.pooledBuffers()).isZero();
    }

    @Test
    @DisplayName("release returns buffer to pool for reuse on subsequent acquire")
    void release_shouldAllowReuseOnSubsequentAcquire() {
        ByteArrayPool pool = new BoundedByteArrayPool(1024, 4);

        byte[] first = pool.acquire();
        pool.release(first);
        assertThat(pool.pooledBuffers()).isEqualTo(1);

        byte[] second = pool.acquire();
        assertThat(second).isSameAs(first);
        assertThat(pool.pooledBuffers()).isZero();
    }

    @Test
    @DisplayName("enforces capacity limit and ignores null or mismatched buffer sizes")
    void release_shouldRespectCapacityAndIgnoreInvalidBuffers() {
        ByteArrayPool pool = new BoundedByteArrayPool(1024, 2);

        byte[] b1 = pool.acquire();
        byte[] b2 = pool.acquire();
        byte[] b3 = pool.acquire();
        pool.release(b1);
        pool.release(b2);
        pool.release(b3);
        pool.release(null);
        pool.release(new byte[512]);

        assertThat(pool.capacity()).isEqualTo(2);
        assertThat(pool.pooledBuffers()).isEqualTo(2);
    }

    @Test
    @DisplayName("default and non-positive constructor arguments fall back to sensible defaults")
    void constructor_shouldUseDefaultsForNonPositiveValues() {
        ByteArrayPool defaultPool = new BoundedByteArrayPool();
        ByteArrayPool fallbackPool = new BoundedByteArrayPool(0, -5);

        assertThat(defaultPool.bufferSizeBytes()).isEqualTo(BoundedByteArrayPool.DEFAULT_BUFFER_SIZE_BYTES);
        assertThat(defaultPool.capacity()).isEqualTo(BoundedByteArrayPool.defaultCapacity());
        assertThat(fallbackPool.bufferSizeBytes()).isEqualTo(BoundedByteArrayPool.DEFAULT_BUFFER_SIZE_BYTES);
        assertThat(fallbackPool.capacity()).isEqualTo(defaultPool.capacity());
    }

    @Test
    @DisplayName("supports concurrent acquire/release across 200 virtual threads")
    void concurrentVirtualThreads_shouldMaintainPoolInvariants() throws Exception {
        ByteArrayPool pool = new BoundedByteArrayPool(1024, 8);
        int threads = 200;
        CountDownLatch gate = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(threads);
            for (int t = 0; t < threads; t++) {
                futures.add(executor.submit(() -> {
                    try {
                        gate.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < 100; i++) {
                        byte[] buf = pool.acquire();
                        try {
                            assertThat(buf).hasSize(1024);
                        } finally {
                            pool.release(buf);
                        }
                    }
                }));
            }
            gate.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(pool.pooledBuffers()).isBetween(0, pool.capacity());
    }
}
