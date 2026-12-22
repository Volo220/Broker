package com.volo.broker.buffer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.ResourceLeakDetector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class NettyLeakExtensionTest {

    @BeforeAll
    static void enableParanoidLeakDetection() {
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    }

    @Test
    @DisplayName("does not fail when all allocated direct buffers are properly released")
    void shouldPassWhenNoBuffersLeak() {
        NettyLeakExtension extension = new NettyLeakExtension();
        ExtensionContext context = mock(ExtensionContext.class);

        extension.beforeEach(context);
        ByteBuf buf = UnpooledByteBufAllocator.DEFAULT.directBuffer(128);
        buf.release();

        assertThatCode(() -> extension.afterEach(context))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("throws AssertionError with LEAK details when a direct buffer is leaked")
    void shouldFailWhenDirectBufferLeaks() {
        NettyLeakExtension extension = new NettyLeakExtension();
        ExtensionContext context = mock(ExtensionContext.class);

        extension.beforeEach(context);
        allocateAndLeakBuffer();

        assertThatThrownBy(() -> extension.afterEach(context))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("LEAK:");
    }

    private static void allocateAndLeakBuffer() {
        ByteBuf leaked = UnpooledByteBufAllocator.DEFAULT.directBuffer(256);
        leaked.writeInt(42);
        // Intentionally not calling leaked.release() so GC + ReferenceQueue detect the leak
    }
}
