package com.volo.broker.persistence.aol.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.Objects;

/**
 * Manages JVM shutdown hook registration and shutdown fsync statistics logging for AOL storage.
 */
final class StorageShutdownHook {

    private static final Logger log = LoggerFactory.getLogger(StorageShutdownHook.class);
    private final Thread hookThread;

    private StorageShutdownHook(Thread hookThread) {
        this.hookThread = hookThread;
    }

    static StorageShutdownHook register(Closeable target) {
        Objects.requireNonNull(target, "target");
        Thread hook = new Thread(() -> {
            try {
                target.close();
            } catch (IOException e) {
                log.error("Error during AOL storage shutdown hook: {}", e.getMessage(), e);
            }
        }, "aol-storage-shutdown-hook");
        try {
            Runtime.getRuntime().addShutdownHook(hook);
        } catch (IllegalStateException ignored) {
        }
        return new StorageShutdownHook(hook);
    }

    void unregisterQuietly() {
        try {
            Runtime.getRuntime().removeShutdownHook(hookThread);
        } catch (IllegalStateException ignored) {
        }
    }

    static void logFsyncStats(long dataForces, long ackForces) {
        log.info("""

                =======================================================
                [AOL Storage Shutdown] Fsync Statistics:
                  - Message data forces (segments)      : {}
                  - State journal forces (state/*.state): {}
                  - Total fsync force() calls           : {}
                =======================================================""",
                dataForces, ackForces, dataForces + ackForces);
    }
}
