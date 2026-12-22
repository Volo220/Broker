package com.volo.broker.buffer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.ResourceLeakDetector;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * JUnit 5 extension that captures Netty {@link ResourceLeakDetector} leak logs
 * and fails the test with an {@link AssertionError} if any direct buffer leaked.
 */
public class NettyLeakExtension implements BeforeEachCallback, AfterEachCallback {

    private static final int GC_CYCLES = 3;
    private static final long GC_PAUSE_MS = 20L;

    private Logger detectorLogger;
    private LeakCapturingAppender appender;

    @Override
    public void beforeEach(ExtensionContext context) {
        detectorLogger = (Logger) LoggerFactory.getLogger(ResourceLeakDetector.class);
        appender = new LeakCapturingAppender();
        appender.start();
        detectorLogger.addAppender(appender);
    }

    @Override
    public void afterEach(ExtensionContext context) {
        if (appender == null || detectorLogger == null) {
            return;
        }
        try {
            forceLeakDetectionCycle();
            List<String> leaks = appender.leaks();
            if (!leaks.isEmpty()) {
                throw new AssertionError("Netty ResourceLeakDetector reported " + leaks.size()
                        + " buffer leak(s):\n" + String.join("\n---\n", leaks));
            }
        } finally {
            detectorLogger.detachAppender(appender);
            appender.stop();
        }
    }

    private static void forceLeakDetectionCycle() {
        for (int i = 0; i < GC_CYCLES; i++) {
            System.gc();
            try {
                Thread.sleep(GC_PAUSE_MS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                break;
            }
            // Allocating and releasing a probe buffer triggers Netty's ReferenceQueue polling
            ByteBuf probe = UnpooledByteBufAllocator.DEFAULT.directBuffer(16);
            probe.release();
        }
    }

    private static final class LeakCapturingAppender extends AppenderBase<ILoggingEvent> {

        private final List<String> leaks = new CopyOnWriteArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLevel().isGreaterOrEqual(Level.ERROR)) {
                String message = event.getFormattedMessage();
                if (message != null && message.contains("LEAK:")) {
                    leaks.add(message);
                }
            }
        }

        List<String> leaks() {
            return List.copyOf(leaks);
        }
    }
}
