package com.volo.broker.persistence.aol.store;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.RecoveryResult;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.engine.FsyncMode;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AolMessageLogStorageTest {

    @TempDir
    Path tempDir;

    // ======================================================================
    // Append
    // ======================================================================

    @Nested
    @DisplayName("append")
    class Append {

        @Test
        void offsets_are_assigned_monotonically_starting_from_zero() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                WriteResult r0 = storage.append("q", msg(1, "A"));
                WriteResult r1 = storage.append("q", msg(2, "B"));
                WriteResult r2 = storage.append("q", msg(3, "C"));

                assertThat(r0.queueOffset()).isZero();
                assertThat(r1.queueOffset()).isEqualTo(1L);
                assertThat(r2.queueOffset()).isEqualTo(2L);
            }
        }

        @Test
        void physical_positions_are_strictly_increasing() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                WriteResult r0 = storage.append("q", msg(1, "hello"));
                WriteResult r1 = storage.append("q", msg(2, "world"));

                assertThat(r0.physicalPosition()).isLessThan(r1.physicalPosition());
            }
        }
    }

    // ======================================================================
    // Recovery — basic
    // ======================================================================

    @Nested
    @DisplayName("recover")
    class Recover {

        @Test
        void empty_queue_returns_empty_recovered_state() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult state = storage.recover("no.such.queue");

                assertThat(state.isEmpty()).isTrue();
                assertThat(state.nextQueueOffset()).isZero();
            }
        }

        @Test
        void all_unacked_messages_are_returned_as_redelivered_after_restart() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                storage.append("q.orders", msg(10, "A"));
                storage.append("q.orders", msg(11, "B"));
                storage.append("q.orders", msg(12, "C"));
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult state = storage.recover("q.orders");

                assertThat(state.liveMessages()).hasSize(3);
                assertThat(state.nextQueueOffset()).isEqualTo(3L);
                assertThat(state.liveMessages()).allMatch(QueuedMessage::isRedelivered);
            }
        }

        @Test
        void acknowledged_messages_are_excluded_from_recovery() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                WriteResult r0 = storage.append("q", msg(1, "A")); // offset 0
                storage.append("q", msg(2, "B"));                  // offset 1
                WriteResult r2 = storage.append("q", msg(3, "C")); // offset 2
                storage.append("q", msg(4, "D"));                  // offset 3

                storage.acknowledge("q", r0.queueOffset()); // ack 0
                storage.acknowledge("q", r2.queueOffset()); // ack 2
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult state = storage.recover("q");

                assertThat(state.liveMessages()).hasSize(2);
                assertThat(state.liveMessages())
                        .extracting(QueuedMessage::getMessageId)
                        .containsExactly(2L, 4L);
                assertThat(state.nextQueueOffset()).isEqualTo(4L);
            }
        }

        @Test
        void next_queue_offset_is_preserved_when_all_messages_are_acknowledged() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                WriteResult r0 = storage.append("q", msg(1, "A"));
                WriteResult r1 = storage.append("q", msg(2, "B"));

                storage.acknowledge("q", r0.queueOffset());
                storage.acknowledge("q", r1.queueOffset());
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult state = storage.recover("q");

                assertThat(state.liveMessages()).isEmpty();
                assertThat(state.nextQueueOffset()).isEqualTo(2L);
            }
        }

        @Test
        void recovery_after_restart_preserves_monotonic_offset_continuity() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                storage.append("q", msg(1, "first"));
                storage.append("q", msg(2, "second"));
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult state = storage.recover("q");
                assertThat(state.nextQueueOffset()).isEqualTo(2L);

                WriteResult r2 = storage.append("q", msg(3, "third"));
                assertThat(r2.queueOffset()).isEqualTo(2L);
            }
        }
    }

    // ======================================================================
    // Recovery — corrupted tail truncation
    // ======================================================================

    @Nested
    @DisplayName("recover with tail corruption")
    class TailCorruption {

        @Test
        void corrupt_trailing_bytes_are_truncated_and_valid_prefix_is_recovered()
                throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                storage.append("q.corrupt", msg(1, "good-1"));
                storage.append("q.corrupt", msg(2, "good-2"));
            }

            Path dataLog = tempDir.resolve("queues")
                    .resolve("00000001")
                    .resolve("data")
                    .resolve("00000000000000000000.log");

            byte[] garbage = new byte[]{0x00, 0x00, 0x00, 0x20, 0x7F, 0x7F, 0x7F, 0x7F};
            Files.write(dataLog, garbage, StandardOpenOption.APPEND);

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult state = storage.recover("q.corrupt");

                assertThat(state.liveMessages()).hasSize(2);
                assertThat(state.nextQueueOffset()).isEqualTo(2L);

                WriteResult r2 = storage.append("q.corrupt", msg(3, "good-3"));
                assertThat(r2.queueOffset()).isEqualTo(2L);
            }
        }
    }

    // ======================================================================
    // Multi-queue isolation
    // ======================================================================

    @Nested
    @DisplayName("multi-queue isolation")
    class MultiQueueIsolation {

        @Test
        void independent_queues_have_independent_offset_sequences() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                WriteResult q1_r0 = storage.append("q1", msg(1, "A"));
                WriteResult q2_r0 = storage.append("q2", msg(2, "B"));

                assertThat(q1_r0.queueOffset()).isZero();
                assertThat(q2_r0.queueOffset()).isZero();
            }
        }

        @Test
        void acks_on_one_queue_do_not_affect_another() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                WriteResult rA = storage.append("qA", msg(1, "A"));
                storage.append("qB", msg(2, "B"));

                storage.acknowledge("qA", rA.queueOffset());
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult stateA = storage.recover("qA");
                RecoveryResult stateB = storage.recover("qB");

                assertThat(stateA.liveMessages()).isEmpty();
                assertThat(stateB.liveMessages()).hasSize(1);
            }
        }

        @Test
        void hierarchical_and_dotted_queue_paths_create_isolated_directories()
                throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                storage.append("finance.payments", msg(1, "pay"));
                storage.append("finance/invoices", msg(2, "inv"));
            }

            Path queuesRoot = tempDir.resolve("queues");
            assertThat(Files.isDirectory(queuesRoot.resolve("00000001"))).isTrue();
            assertThat(Files.isDirectory(queuesRoot.resolve("00000002"))).isTrue();
            assertThat(Files.exists(tempDir.resolve("broker.meta"))).isTrue();

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                assertThat(storage.recover("finance.payments").liveMessages()).hasSize(1);
                assertThat(storage.recover("finance/invoices").liveMessages()).hasSize(1);
            }
        }
    }

    // ======================================================================
    // Delete Queue
    // ======================================================================

    @Nested
    @DisplayName("deleteQueue")
    class DeleteQueue {

        @Test
        void deleteQueue_removesQueueDirectoryAndRegistryEntry() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                storage.append("orders.del", msg(1, "A"));
                Path queueDir = tempDir.resolve("queues").resolve("00000001");
                assertThat(Files.isDirectory(queueDir)).isTrue();
                assertThat(Files.isDirectory(queueDir.resolve("data"))).isTrue();
                assertThat(Files.isDirectory(queueDir.resolve("state"))).isTrue();
                assertThat(Files.isDirectory(queueDir.resolve("index"))).isTrue();
                assertThat(Files.isDirectory(queueDir.resolve("checkpoint"))).isTrue();

                storage.deleteQueue("orders.del");

                assertThat(Files.exists(queueDir)).isFalse();
                assertThat(storage.recover("orders.del").isEmpty()).isTrue();

                WriteResult next = storage.append("orders.del", msg(2, "B"));
                assertThat(next.queueOffset()).isZero();
                assertThat(Files.isDirectory(tempDir.resolve("queues").resolve("00000002"))).isTrue();
            }
        }

        @Test
        void deleteQueue_unknownQueueDoesNotThrow() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                storage.deleteQueue("does.not.exist");
            }
        }
    }

    // ======================================================================
    // Engine & Fsync Modes
    // ======================================================================

    @Nested
    @DisplayName("engine & fsync modes")
    class EngineAndFsyncModes {

        @Test
        void parallel_fsync_mode_appends_and_recovers_correctly() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir, AolStorageOptions.defaults().withFsyncMode(FsyncMode.PARALLEL))) {
                assertThat(storage.getFsyncMode()).isEqualTo(com.volo.broker.persistence.aol.engine.FsyncMode.PARALLEL);

                storage.append("q.par", msg(1, "msg1"));
                storage.append("q.par", msg(2, "msg2"));
                storage.acknowledge("q.par", 0L);
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir, AolStorageOptions.defaults().withFsyncMode(FsyncMode.PARALLEL))) {
                RecoveryResult res = storage.recover("q.par");
                assertThat(res.liveMessages()).hasSize(1);
                assertThat(res.liveMessages().get(0).getMessageId()).isEqualTo(2L);
            }
        }

        @Test
        void dynamic_switching_between_sequential_and_parallel_fsync() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir, AolStorageOptions.defaults().withFsyncMode(FsyncMode.SEQUENTIAL))) {
                assertThat(storage.getFsyncMode()).isEqualTo(com.volo.broker.persistence.aol.engine.FsyncMode.SEQUENTIAL);

                storage.append("q.dyn", msg(1, "first"));

                storage.setFsyncMode(com.volo.broker.persistence.aol.engine.FsyncMode.PARALLEL);
                assertThat(storage.getFsyncMode()).isEqualTo(com.volo.broker.persistence.aol.engine.FsyncMode.PARALLEL);
                storage.append("q.dyn", msg(2, "second"));

                storage.setFsyncMode(com.volo.broker.persistence.aol.engine.FsyncMode.SEQUENTIAL);
                assertThat(storage.getFsyncMode()).isEqualTo(com.volo.broker.persistence.aol.engine.FsyncMode.SEQUENTIAL);
                storage.append("q.dyn", msg(3, "third"));
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(tempDir)) {
                RecoveryResult res = storage.recover("q.dyn");
                assertThat(res.liveMessages()).hasSize(3);
            }
        }

        @Test
        void mpsc_engine_mode_appends_and_recovers_correctly() throws IOException {
            try (AolMessageLogStorage storage = new AolMessageLogStorage(
                    tempDir,
                    AolStorageOptions.defaults().withFsyncMode(FsyncMode.PARALLEL))) {
                assertThat(storage.getFsyncMode()).isEqualTo(com.volo.broker.persistence.aol.engine.FsyncMode.PARALLEL);
                assertThat(storage.getMpscEngine()).isNotNull();

                storage.append("q.mpsc", msg(1, "mpsc1"));
                storage.append("q.mpsc", msg(2, "mpsc2"));
                storage.acknowledge("q.mpsc", 0L);
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(
                    tempDir,
                    AolStorageOptions.defaults().withFsyncMode(FsyncMode.PARALLEL))) {
                RecoveryResult res = storage.recover("q.mpsc");
                assertThat(res.liveMessages()).hasSize(1);
                assertThat(res.liveMessages().get(0).getMessageId()).isEqualTo(2L);
            }
        }

        @Test
        void fsync_statistics_track_data_and_ack_forces_separately() throws IOException {
            AolMessageLogStorage storage = new AolMessageLogStorage(tempDir, AolStorageOptions.defaults().withSyncAck(true));
            storage.append("q.stats", msg(1, "data1"));
            storage.acknowledge("q.stats", 0L);

            assertThat(storage.getDataForceCount()).isGreaterThanOrEqualTo(1L);
            assertThat(storage.getAckForceCount()).isGreaterThanOrEqualTo(1L);
            assertThat(storage.getForceCount()).isEqualTo(storage.getDataForceCount() + storage.getAckForceCount());

            // Close prints statistics and is idempotent
            storage.close();
            storage.close(); // second close should not throw or fail
        }

        @Test
        void multi_segment_rollover_and_recovery_preserves_all_unacked_messages() throws IOException {
            var registry = new com.volo.broker.persistence.aol.metadata.QueueStorageRegistry(tempDir);
            var policy = new com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy(256L, 4096);
            try (AolMessageLogStorage storage = new AolMessageLogStorage(
                    registry, AolStorageOptions.defaults().withDataRolloverPolicy(policy))) {
                for (int i = 0; i < 6; i++) {
                    storage.append("q.seg", msg(i + 1, "payload-" + "x".repeat(80) + "-" + i));
                }
                storage.acknowledge("q.seg", 1L);
                storage.acknowledge("q.seg", 4L);
            }

            Path dataDir = tempDir.resolve("queues").resolve("00000001").resolve("data");
            try (var files = Files.list(dataDir)) {
                long segmentCount = files.filter(p -> p.toString().endsWith(".log")).count();
                assertThat(segmentCount).isGreaterThanOrEqualTo(3L);
            }

            try (AolMessageLogStorage storage = new AolMessageLogStorage(
                    registry, AolStorageOptions.defaults().withDataRolloverPolicy(policy))) {
                RecoveryResult res = storage.recover("q.seg");
                assertThat(res.nextQueueOffset()).isEqualTo(6L);
                assertThat(res.liveMessages())
                        .extracting(QueuedMessage::getMessageId)
                        .containsExactly(1L, 3L, 4L, 6L);
            }
        }

        @Test
        void state_journal_creates_state_segment_without_acked_bin_and_supports_drop() throws IOException {
            var registry = new com.volo.broker.persistence.aol.metadata.QueueStorageRegistry(tempDir);
            try (AolMessageLogStorage storage = new AolMessageLogStorage(registry, AolStorageOptions.defaults().withSyncAck(true))) {
                storage.append("q.state", msg(1, "a"));
                storage.append("q.state", msg(2, "b"));
                storage.append("q.state", msg(3, "c"));
                storage.acknowledge("q.state", 0L);
                storage.drop("q.state", 1L);
            }

            Path stateDir = tempDir.resolve("queues").resolve("00000001").resolve("state");
            assertThat(Files.exists(stateDir.resolve("acked.bin"))).isFalse();
            assertThat(Files.exists(stateDir.resolve("00000000000000000000.state"))).isTrue();

            try (AolMessageLogStorage storage = new AolMessageLogStorage(registry, AolStorageOptions.defaults().withSyncAck(true))) {
                RecoveryResult res = storage.recover("q.state");
                assertThat(res.nextQueueOffset()).isEqualTo(3L);
                assertThat(res.liveMessages())
                        .extracting(QueuedMessage::getMessageId)
                        .containsExactly(3L);
            }
        }

        @Test
        void empty_sealed_data_segment_is_deleted_after_ack_and_next_offset_survives_restart() throws IOException {
            var registry = new com.volo.broker.persistence.aol.metadata.QueueStorageRegistry(tempDir);
            var policy = new com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy(256L, 4096);
            try (AolMessageLogStorage storage = new AolMessageLogStorage(
                    registry, AolStorageOptions.defaults().withSyncAck(true).withDataRolloverPolicy(policy))) {
                for (int i = 0; i < 4; i++) {
                    storage.append("q.reclaim", msg(i + 1, "p-" + "x".repeat(120) + "-" + i));
                }
                // Ack all messages in the earlier sealed segments (0, 1, 2); keep offset 3 in active segment
                storage.acknowledge("q.reclaim", 0L);
                storage.acknowledge("q.reclaim", 1L);
                storage.acknowledge("q.reclaim", 2L);
            }

            Path dataDir = tempDir.resolve("queues").resolve("00000001").resolve("data");
            assertThat(Files.exists(dataDir.resolve("00000000000000000000.log"))).isFalse();
            assertThat(Files.exists(dataDir.resolve("00000000000000000001.log"))).isFalse();
            assertThat(Files.exists(dataDir.resolve("00000000000000000002.log"))).isFalse();
            assertThat(Files.exists(dataDir.resolve("00000000000000000003.log"))).isTrue();

            try (AolMessageLogStorage storage = new AolMessageLogStorage(
                    registry, AolStorageOptions.defaults().withSyncAck(true).withDataRolloverPolicy(policy))) {
                RecoveryResult res = storage.recover("q.reclaim");
                assertThat(res.nextQueueOffset()).isEqualTo(4L);
                assertThat(res.liveMessages())
                        .extracting(QueuedMessage::getMessageId)
                        .containsExactly(4L);

                WriteResult r4 = storage.append("q.reclaim", msg(5, "after-restart"));
                assertThat(r4.queueOffset()).isEqualTo(4L);
            }
        }

        @Test
        void corrupt_tail_in_active_state_segment_is_truncated_preserving_valid_acks() throws IOException {
            var registry = new com.volo.broker.persistence.aol.metadata.QueueStorageRegistry(tempDir);
            try (AolMessageLogStorage storage = new AolMessageLogStorage(registry, AolStorageOptions.defaults().withSyncAck(true))) {
                storage.append("q.statecorrupt", msg(1, "a"));
                storage.append("q.statecorrupt", msg(2, "b"));
                storage.acknowledge("q.statecorrupt", 0L);
            }

            Path stateFile = tempDir.resolve("queues").resolve("00000001").resolve("state")
                    .resolve("00000000000000000000.state");
            Files.write(stateFile, new byte[]{0x00, 0x00, 0x00, 0x20, 0x01, 0x01, 0x7F}, StandardOpenOption.APPEND);

            try (AolMessageLogStorage storage = new AolMessageLogStorage(registry, AolStorageOptions.defaults().withSyncAck(true))) {
                RecoveryResult res = storage.recover("q.statecorrupt");
                assertThat(res.liveMessages())
                        .extracting(QueuedMessage::getMessageId)
                        .containsExactly(2L);
            }
        }

        @Test
        void sparse_index_is_created_reclaimed_with_segment_and_rebuilt_when_corrupt() throws IOException {
            var registry = new com.volo.broker.persistence.aol.metadata.QueueStorageRegistry(tempDir);
            var rollover = new com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy(100L, 4096);
            var options = new AolStorageOptions(
                    true, null, null, FsyncMode.PARALLEL, rollover, null, null,
                    new com.volo.broker.persistence.aol.index.SparseIndexPolicy(2));

            try (AolMessageLogStorage storage = new AolMessageLogStorage(registry, options)) {
                storage.append("q.idx", msg(1, "payload-00001"));
                storage.append("q.idx", msg(2, "payload-00002"));
                storage.append("q.idx", msg(3, "payload-00003"));

                Path indexDir = tempDir.resolve("queues").resolve("00000001").resolve("index");
                assertThat(Files.exists(indexDir.resolve("00000000000000000000.idx"))).isTrue();

                // Acking offset 0 marks sealed segment 0 empty for reclamation
                storage.acknowledge("q.idx", 0L);
            }

            Path indexDir = tempDir.resolve("queues").resolve("00000001").resolve("index");
            assertThat(Files.exists(indexDir.resolve("00000000000000000000.idx"))).isFalse();

            // Corrupt remaining .idx before restart; recovery must succeed and rebuild .idx
            Path remainingIdx;
            try (var stream = Files.list(indexDir)) {
                remainingIdx = stream.filter(p -> p.getFileName().toString().endsWith(".idx"))
                        .findFirst().orElseThrow();
            }
            Files.write(remainingIdx, new byte[]{9, 9, 9, 9});

            try (AolMessageLogStorage storage = new AolMessageLogStorage(registry, options)) {
                RecoveryResult res = storage.recover("q.idx");
                assertThat(res.liveMessages())
                        .extracting(QueuedMessage::getMessageId)
                        .containsExactly(2L, 3L);
                assertThat(Files.size(remainingIdx)).isGreaterThanOrEqualTo(32L);
            }
        }
    }

    // ======================================================================
    // Helpers
    // ======================================================================

    private static QueuedMessage msg(long id, String payload) {
        return new QueuedMessage(id, payload.getBytes(), Map.of(),
                "routing.key", 1_700_000_000_000L, false, 0);
    }
}

