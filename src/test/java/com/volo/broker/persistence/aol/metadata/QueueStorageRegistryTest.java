package com.volo.broker.persistence.aol.metadata;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueueStorageRegistryTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("getOrAllocateId assigns monotonic IDs starting at 1 and is idempotent")
    void getOrAllocateId_assignsMonotonicIdsAndIsIdempotent() throws IOException {
        QueueStorageRegistry registry = new QueueStorageRegistry(tempDir);

        long id1 = registry.getOrAllocateId("orders.created");
        long id2 = registry.getOrAllocateId("finance/payments");
        long id1Again = registry.getOrAllocateId("orders.created");

        assertThat(id1).isEqualTo(1L);
        assertThat(id2).isEqualTo(2L);
        assertThat(id1Again).isEqualTo(1L);
        assertThat(Files.exists(tempDir.resolve("broker.meta"))).isTrue();
    }

    @Test
    @DisplayName("registry persists mappings in broker.meta across restarts")
    void persistence_survivesRestart() throws IOException {
        QueueStorageRegistry first = new QueueStorageRegistry(tempDir);
        long ordersId = first.getOrAllocateId("orders.created");
        long paymentsId = first.getOrAllocateId("finance/payments/eu");

        QueueStorageRegistry reloaded = new QueueStorageRegistry(tempDir);

        assertThat(reloaded.findId("orders.created")).hasValue(ordersId);
        assertThat(reloaded.findId("finance/payments/eu")).hasValue(paymentsId);
        assertThat(reloaded.findId("unknown.queue")).isEmpty();
        assertThat(reloaded.getOrAllocateId("new.queue")).isEqualTo(3L);
    }

    @Test
    @DisplayName("remove deletes mapping and re-creating queue allocates a fresh ID without reuse")
    void remove_doesNotReuseOldQueueId() throws IOException {
        QueueStorageRegistry registry = new QueueStorageRegistry(tempDir);
        long firstId = registry.getOrAllocateId("orders.created");
        assertThat(firstId).isEqualTo(1L);

        registry.remove("orders.created");
        assertThat(registry.findId("orders.created")).isEmpty();

        long secondId = registry.getOrAllocateId("orders.created");
        assertThat(secondId).isEqualTo(2L);

        QueueStorageRegistry reloaded = new QueueStorageRegistry(tempDir);
        assertThat(reloaded.findId("orders.created")).hasValue(2L);
    }

    @Test
    @DisplayName("directory helpers resolve 8-digit queueId paths and create/delete directory tree")
    void directoryHelpers_createAndDeleteQueueTree() throws IOException {
        QueueStorageRegistry registry = new QueueStorageRegistry(tempDir);
        long id = registry.getOrAllocateId("orders/eu.created");

        assertThat(QueueStorageRegistry.formatQueueId(id)).isEqualTo("00000001");
        assertThat(registry.queueDir(id)).isEqualTo(tempDir.resolve("queues").resolve("00000001"));
        assertThat(registry.manifestFile(id)).isEqualTo(tempDir.resolve("queues/00000001/queue.json"));
        assertThat(registry.dataDir(id)).isEqualTo(tempDir.resolve("queues/00000001/data"));
        assertThat(registry.stateDir(id)).isEqualTo(tempDir.resolve("queues/00000001/state"));
        assertThat(registry.indexDir(id)).isEqualTo(tempDir.resolve("queues/00000001/index"));
        assertThat(registry.checkpointDir(id)).isEqualTo(tempDir.resolve("queues/00000001/checkpoint"));

        registry.ensureQueueDirectories(id);
        assertThat(Files.isDirectory(registry.dataDir(id))).isTrue();
        assertThat(Files.isDirectory(registry.stateDir(id))).isTrue();
        assertThat(Files.isDirectory(registry.indexDir(id))).isTrue();
        assertThat(Files.isDirectory(registry.checkpointDir(id))).isTrue();

        Files.writeString(registry.dataDir(id).resolve("dummy.log"), "test");
        registry.deleteQueueDirectory(id);
        assertThat(Files.exists(registry.queueDir(id))).isFalse();
    }

    @Test
    @DisplayName("invalid queuePath throws IllegalArgumentException")
    void invalidQueuePath_throwsIllegalArgumentException() {
        QueueStorageRegistry registry = new QueueStorageRegistry(tempDir);

        assertThatThrownBy(() -> registry.getOrAllocateId(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> registry.getOrAllocateId("   "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> registry.findId(""))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
