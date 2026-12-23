package com.volo.broker.diagnostics.memory;

import com.volo.broker.broker.flow.GlobalMemoryGuard;
import com.volo.broker.broker.queue.QueueManager;
import com.volo.broker.buffer.HeapPayloadAllocator;
import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.config.MemorySamplerProperties;
import com.volo.broker.diagnostics.memory.HostMemoryProvider.HostMemorySnapshot;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MemoryMetricsCollectorTest {

    @Test
    void collect_shouldReturnValidSnapshotFromStandardJvm() {
        MemorySamplerProperties props = new MemorySamplerProperties(
                true,
                1000,
                new MemorySamplerProperties.CsvConfig(true, "logs/test.csv", false),
                new MemorySamplerProperties.ConsoleConfig(true, 5),
                new MemorySamplerProperties.MetricsConfig(true, true, true, true)
        );

        GlobalMemoryGuard guard = new GlobalMemoryGuard(1000L, 500L);
        guard.recordBytesAdded(1024 * 1024);

        QueueManager queueManager = mock(QueueManager.class);
        when(queueManager.all()).thenReturn(java.util.List.of());

        HostMemoryProvider hostMemoryProvider = () -> new HostMemorySnapshot(8_000_000_000L, 16_000_000_000L);
        MemoryMetricsCollector collector = new MemoryMetricsCollector(props, hostMemoryProvider, guard, queueManager);

        MemoryMetricsSnapshot snapshot = collector.collect();

        assertThat(snapshot).isNotNull();
        assertThat(snapshot.timestamp()).isNotNull();
        assertThat(snapshot.uptimeSec()).isGreaterThanOrEqualTo(0);
        assertThat(snapshot.heapUsedBytes()).isPositive();
        assertThat(snapshot.heapCommittedBytes()).isPositive();
        assertThat(snapshot.heapMaxBytes()).isPositive();
        assertThat(snapshot.liveThreads()).isPositive();
        assertThat(snapshot.brokerReadyBytes()).isEqualTo(1024 * 1024);
        assertThat(snapshot.totalQueues()).isZero();
        assertThat(snapshot.osFreeMemoryBytes()).isEqualTo(8_000_000_000L);
        assertThat(snapshot.osTotalMemoryBytes()).isEqualTo(16_000_000_000L);
    }

    @Test
    void collect_withDisabledMetrics_shouldSetNegativeValues() {
        MemorySamplerProperties props = new MemorySamplerProperties(
                true,
                1000,
                null,
                null,
                new MemorySamplerProperties.MetricsConfig(false, false, false, false)
        );

        MemoryMetricsCollector collector = new MemoryMetricsCollector(props, null, null, null);

        MemoryMetricsSnapshot snapshot = collector.collect();

        assertThat(snapshot.gcCount()).isEqualTo(-1L);
        assertThat(snapshot.gcTimeMs()).isEqualTo(-1L);
        assertThat(snapshot.directMemoryUsedBytes()).isEqualTo(-1L);
        assertThat(snapshot.liveThreads()).isEqualTo(-1);
        assertThat(snapshot.brokerReadyBytes()).isEqualTo(-1L);
        assertThat(snapshot.totalQueues()).isEqualTo(-1);
        assertThat(snapshot.osFreeMemoryBytes()).isEqualTo(-1L);
        assertThat(snapshot.osTotalMemoryBytes()).isEqualTo(-1L);
    }

    @Test
    void collect_whenHostMemoryProviderFailsOrReturnsNull_setsUnavailableOsMemory() {
        MemorySamplerProperties props = new MemorySamplerProperties(
                true,
                1000,
                null,
                null,
                new MemorySamplerProperties.MetricsConfig(true, true, true, true)
        );

        MemoryMetricsCollector failingCollector = new MemoryMetricsCollector(
                props,
                () -> {
                    throw new RuntimeException("provider failure");
                },
                null,
                null
        );
        MemoryMetricsSnapshot failedSnapshot = failingCollector.collect();
        assertThat(failedSnapshot.osFreeMemoryBytes()).isEqualTo(-1L);
        assertThat(failedSnapshot.osTotalMemoryBytes()).isEqualTo(-1L);

        MemoryMetricsCollector nullResultCollector = new MemoryMetricsCollector(props, () -> null, null, null);
        MemoryMetricsSnapshot nullSnapshot = nullResultCollector.collect();
        assertThat(nullSnapshot.osFreeMemoryBytes()).isEqualTo(-1L);
        assertThat(nullSnapshot.osTotalMemoryBytes()).isEqualTo(-1L);
    }

    @Test
    void collect_includesPayloadDirectMetricsFromAllocatorAndLimit() {
        MemorySamplerProperties.MetricsConfig metricsConfig =
                new MemorySamplerProperties.MetricsConfig(true, true, true, true);
        PayloadAllocator allocator = mock(PayloadAllocator.class);
        when(allocator.usedDirectBytes()).thenReturn(64L * 1024 * 1024);
        when(allocator.liveBuffers()).thenReturn(128L);

        long maxDirectBytes = 512L * 1024 * 1024;
        MemoryMetricsCollector collector = new MemoryMetricsCollector(
                metricsConfig,
                ManagementFactory.getMemoryMXBean(),
                ManagementFactory.getThreadMXBean(),
                ManagementFactory.getRuntimeMXBean(),
                ManagementFactory.getGarbageCollectorMXBeans(),
                ManagementFactory.getMemoryPoolMXBeans(),
                ManagementFactory.getPlatformMXBeans(java.lang.management.BufferPoolMXBean.class),
                null,
                null,
                null,
                allocator,
                maxDirectBytes
        );

        MemoryMetricsSnapshot snapshot = collector.collect();

        assertThat(snapshot.payloadDirectUsedBytes()).isEqualTo(64L * 1024 * 1024);
        assertThat(snapshot.payloadLiveBuffers()).isEqualTo(128L);
        assertThat(snapshot.maxDirectMemoryBytes()).isEqualTo(maxDirectBytes);
    }

    @Test
    void collect_withHeapAllocatorAndDisabledDirectMemory_respectsFlags() {
        MemorySamplerProperties props = new MemorySamplerProperties(
                true, 1000, null, null,
                new MemorySamplerProperties.MetricsConfig(true, true, true, true)
        );
        MemoryMetricsCollector heapCollector = new MemoryMetricsCollector(
                props, null, null, null, new HeapPayloadAllocator()
        );
        MemoryMetricsSnapshot heapSnapshot = heapCollector.collect();
        assertThat(heapSnapshot.payloadDirectUsedBytes()).isZero();
        assertThat(heapSnapshot.payloadLiveBuffers()).isZero();
        assertThat(heapSnapshot.maxDirectMemoryBytes()).isPositive();

        MemorySamplerProperties disabledProps = new MemorySamplerProperties(
                true, 1000, null, null,
                new MemorySamplerProperties.MetricsConfig(true, false, true, true)
        );
        PayloadAllocator allocator = mock(PayloadAllocator.class);
        MemoryMetricsCollector disabledCollector = new MemoryMetricsCollector(
                disabledProps, null, null, null, allocator
        );
        MemoryMetricsSnapshot disabledSnapshot = disabledCollector.collect();
        assertThat(disabledSnapshot.payloadDirectUsedBytes()).isEqualTo(-1L);
        assertThat(disabledSnapshot.payloadLiveBuffers()).isEqualTo(-1L);
        assertThat(disabledSnapshot.maxDirectMemoryBytes()).isEqualTo(-1L);
    }
}
