package com.volo.broker.diagnostics.memory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.management.RuntimeMXBean;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DirectMemoryLimitResolverTest {

    private static final long FALLBACK_HEAP = 512L * 1024 * 1024;

    @ParameterizedTest
    @CsvSource({
            "-XX:MaxDirectMemorySize=1024, 1024",
            "-XX:MaxDirectMemorySize=64k, 65536",
            "-XX:MaxDirectMemorySize=64K, 65536",
            "-XX:MaxDirectMemorySize=128m, 134217728",
            "-XX:MaxDirectMemorySize=128M, 134217728",
            "-XX:MaxDirectMemorySize=2g, 2147483648",
            "-XX:MaxDirectMemorySize=2G, 2147483648",
            "-XX:MaxDirectMemorySize=1t, 1099511627776",
            "-XX:MaxDirectMemorySize=1T, 1099511627776"
    })
    void resolve_parsesValidMaxDirectMemorySizeFlag(String flag, long expectedBytes) {
        RuntimeMXBean runtimeMXBean = mock(RuntimeMXBean.class);
        when(runtimeMXBean.getInputArguments()).thenReturn(List.of("-Xmx1g", flag, "-XX:+UseG1GC"));

        long resolved = DirectMemoryLimitResolver.resolve(runtimeMXBean, FALLBACK_HEAP);

        assertThat(resolved).isEqualTo(expectedBytes);
    }

    @Test
    void resolve_usesLastMatchingFlagWhenMultiplePresent() {
        RuntimeMXBean runtimeMXBean = mock(RuntimeMXBean.class);
        when(runtimeMXBean.getInputArguments()).thenReturn(List.of(
                "-XX:MaxDirectMemorySize=256m",
                "-XX:MaxDirectMemorySize=1g"
        ));

        long resolved = DirectMemoryLimitResolver.resolve(runtimeMXBean, FALLBACK_HEAP);

        assertThat(resolved).isEqualTo(1024L * 1024 * 1024);
    }

    @Test
    void resolve_fallsBackToMaxHeapWhenFlagAbsentOrZeroOrInvalid() {
        RuntimeMXBean absentBean = mock(RuntimeMXBean.class);
        when(absentBean.getInputArguments()).thenReturn(List.of("-Xmx512m"));
        assertThat(DirectMemoryLimitResolver.resolve(absentBean, FALLBACK_HEAP)).isEqualTo(FALLBACK_HEAP);

        RuntimeMXBean zeroBean = mock(RuntimeMXBean.class);
        when(zeroBean.getInputArguments()).thenReturn(List.of("-XX:MaxDirectMemorySize=0"));
        assertThat(DirectMemoryLimitResolver.resolve(zeroBean, FALLBACK_HEAP)).isEqualTo(FALLBACK_HEAP);

        RuntimeMXBean invalidBean = mock(RuntimeMXBean.class);
        when(invalidBean.getInputArguments()).thenReturn(List.of("-XX:MaxDirectMemorySize=abc"));
        assertThat(DirectMemoryLimitResolver.resolve(invalidBean, FALLBACK_HEAP)).isEqualTo(FALLBACK_HEAP);

        RuntimeMXBean overflowBean = mock(RuntimeMXBean.class);
        when(overflowBean.getInputArguments()).thenReturn(List.of("-XX:MaxDirectMemorySize=999999999t"));
        assertThat(DirectMemoryLimitResolver.resolve(overflowBean, FALLBACK_HEAP)).isEqualTo(FALLBACK_HEAP);
    }

    @Test
    void resolve_handlesNullRuntimeMxBean() {
        assertThat(DirectMemoryLimitResolver.resolve(null, FALLBACK_HEAP)).isEqualTo(FALLBACK_HEAP);
        assertThat(DirectMemoryLimitResolver.resolve(null, -1L)).isEqualTo(-1L);
    }
}
