package com.volo.broker.persistence.aol.checkpoint;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class CheckpointStoreTest {

    @TempDir
    Path tempDir;

    private final CheckpointStore store = new CheckpointStore();

    @Test
    @DisplayName("writes atomic snapshot without leaving .tmp files and loads latest")
    void writesAndLoadsLatestSnapshot() throws IOException {
        Path cpDir = tempDir.resolve("checkpoint");
        CheckpointSnapshot snap = CheckpointSnapshot.of(1L, 1000L, 10L, 20L,
                List.of(new SegmentSnapshot(0L, 19L, 5, true, new byte[]{0x0F})));

        Path written = store.write(cpDir, snap, 2);

        assertThat(written).exists();
        assertThat(written.getFileName().toString()).isEqualTo("checkpoint-00000001.snapshot");
        assertThat(cpDir.resolve("checkpoint-00000001.tmp")).doesNotExist();

        Optional<CheckpointSnapshot> loaded = store.loadLatestValid(cpDir);
        assertThat(loaded).isPresent();
        assertThat(loaded.get()).isEqualTo(snap);
    }

    @Test
    @DisplayName("retains only maxRetainedSnapshots newest snapshots")
    void retainsOnlyNewestSnapshots() throws IOException {
        Path cpDir = tempDir.resolve("checkpoint");
        for (long gen = 1; gen <= 4; gen++) {
            store.write(cpDir, CheckpointSnapshot.of(gen, gen * 100, gen * 10, gen * 5, List.of()), 2);
        }

        assertThat(cpDir.resolve(CheckpointStore.formatSnapshotName(1L))).doesNotExist();
        assertThat(cpDir.resolve(CheckpointStore.formatSnapshotName(2L))).doesNotExist();
        assertThat(cpDir.resolve(CheckpointStore.formatSnapshotName(3L))).exists();
        assertThat(cpDir.resolve(CheckpointStore.formatSnapshotName(4L))).exists();

        Optional<CheckpointSnapshot> loaded = store.loadLatestValid(cpDir);
        assertThat(loaded).isPresent();
        assertThat(loaded.get().generation()).isEqualTo(4L);
    }

    @Test
    @DisplayName("ignores orphan .tmp and falls back to previous valid generation when newest is corrupted")
    void fallsBackToPreviousValidSnapshotOnCorruption() throws IOException {
        Path cpDir = tempDir.resolve("checkpoint");
        CheckpointSnapshot gen1 = CheckpointSnapshot.of(1L, 100L, 5L, 10L, List.of());
        CheckpointSnapshot gen2 = CheckpointSnapshot.of(2L, 200L, 15L, 20L, List.of());
        store.write(cpDir, gen1, 3);
        Path path2 = store.write(cpDir, gen2, 3);

        // Corrupt newest snapshot (generation 2)
        byte[] bytes = Files.readAllBytes(path2);
        bytes[bytes.length - 1] ^= 0xFF;
        Files.write(path2, bytes);

        // Leave an incomplete .tmp for generation 3
        Files.write(cpDir.resolve(CheckpointStore.formatTempName(3L)), new byte[]{1, 2, 3});

        Optional<CheckpointSnapshot> loaded = store.loadLatestValid(cpDir);

        assertThat(loaded).isPresent();
        assertThat(loaded.get()).isEqualTo(gen1);
        assertThat(cpDir.resolve(CheckpointStore.formatTempName(3L))).doesNotExist();
    }

    @Test
    @DisplayName("returns empty when directory does not exist or all snapshots are corrupted")
    void returnsEmptyWhenNoValidSnapshotExists() throws IOException {
        Path missing = tempDir.resolve("missing");
        assertThat(store.loadLatestValid(missing)).isEmpty();

        Path cpDir = tempDir.resolve("corrupt");
        Path path1 = store.write(cpDir, CheckpointSnapshot.of(1L, 100L, 0L, 1L, List.of()), 2);
        Files.write(path1, new byte[]{0, 1, 2});

        assertThat(store.loadLatestValid(cpDir)).isEmpty();
    }
}
