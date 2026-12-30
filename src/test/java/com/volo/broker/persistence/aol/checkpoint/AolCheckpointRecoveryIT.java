package com.volo.broker.persistence.aol.checkpoint;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.NettyLeakExtension;
import com.volo.broker.buffer.NettyPayloadAllocator;
import com.volo.broker.persistence.aol.api.RecoveryResult;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateJournalRolloverPolicy;
import com.volo.broker.persistence.aol.store.AolMessageLogStorage;
import com.volo.broker.persistence.aol.store.AolStorageOptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("AolCheckpointRecoveryIT")
@ExtendWith(NettyLeakExtension.class)
class AolCheckpointRecoveryIT {

    @TempDir
    Path baseDir;

    private static final String QUEUE = "orders.created";

    @Test
    @DisplayName("checkpoints state, prunes obsolete state segments, and fast-recovers with delta replay")
    void checkpointsPrunesStateAndFastRecoversWithDeltaReplay() throws IOException {
        AolStorageOptions options = smallSegmentOptions(new NettyPayloadAllocator(64),
                new CheckpointPolicy(10_000_000L, 600_000L, 2, 30L, false));

        try (AolMessageLogStorage storage = new AolMessageLogStorage(baseDir, options)) {
            for (int i = 0; i < 10; i++) {
                storage.append(QUEUE, msg(i + 1L, 120));
            }
            for (long off = 0; off < 6; off++) {
                storage.acknowledge(QUEUE, off);
            }

            assertThat(storage.checkpoint(QUEUE)).isTrue();

            long queueId = new QueueStorageRegistry(baseDir).findId(QUEUE).orElseThrow();
            Path cpDir = baseDir.resolve("queues/%08d/checkpoint".formatted(queueId));
            Path stateDir = baseDir.resolve("queues/%08d/state".formatted(queueId));
            assertThat(listFiles(cpDir, ".snapshot")).containsExactly("checkpoint-00000001.snapshot");
            // Older sealed state segments were pruned; only the latest state segment remains
            assertThat(listFiles(stateDir, ".state")).hasSize(1);

            // Delta operations after checkpoint: append 2 more and ACK offset 6 + DROP offset 10
            WriteResult w10 = storage.append(QUEUE, msg(11L, 120));
            WriteResult w11 = storage.append(QUEUE, msg(12L, 120));
            assertThat(w10.queueOffset()).isEqualTo(10L);
            assertThat(w11.queueOffset()).isEqualTo(11L);
            storage.acknowledge(QUEUE, 6L);
            storage.drop(QUEUE, 10L);
        }

        try (AolMessageLogStorage reopened = new AolMessageLogStorage(baseDir, options)) {
            RecoveryResult recovered = reopened.recover(QUEUE);
            assertThat(recovered.nextQueueOffset()).isEqualTo(12L);
            assertThat(recovered.liveMessages())
                    .extracting(QueuedMessage::getQueueOffset)
                    .containsExactly(7L, 8L, 9L, 11L);
            assertThat(recovered.liveMessages()).allMatch(QueuedMessage::isRedelivered);

            // Release recovered off-heap payloads
            recovered.liveMessages().forEach(m -> m.getPayload().release());

            // ACKing remaining messages in sealed segments after checkpoint recovery reclaims them
            reopened.acknowledge(QUEUE, 7L);
            reopened.acknowledge(QUEUE, 8L);
            reopened.acknowledge(QUEUE, 9L);
        }
    }

    @Test
    @DisplayName("falls back to previous valid snapshot and replays delta when newest snapshot is corrupted")
    void fallsBackToPreviousSnapshotOnCorruption() throws IOException {
        AolStorageOptions options = smallSegmentOptions(new NettyPayloadAllocator(64),
                new CheckpointPolicy(10_000_000L, 600_000L, 2, 30L, false));

        try (AolMessageLogStorage storage = new AolMessageLogStorage(baseDir, options)) {
            for (int i = 0; i < 6; i++) {
                storage.append(QUEUE, msg(i + 1L, 120));
            }
            storage.acknowledge(QUEUE, 0L);
            storage.acknowledge(QUEUE, 1L);
            assertThat(storage.checkpoint(QUEUE)).isTrue(); // gen 1

            storage.acknowledge(QUEUE, 2L);
            storage.acknowledge(QUEUE, 3L);
            assertThat(storage.checkpoint(QUEUE)).isTrue(); // gen 2

            // Corrupt gen 2 and leave an incomplete .tmp for gen 3
            long queueId = new QueueStorageRegistry(baseDir).findId(QUEUE).orElseThrow();
            Path cpDir = baseDir.resolve("queues/%08d/checkpoint".formatted(queueId));
            Path gen2 = cpDir.resolve("checkpoint-00000002.snapshot");
            byte[] bytes = Files.readAllBytes(gen2);
            bytes[bytes.length - 1] ^= 0x5A;
            Files.write(gen2, bytes);
            Files.write(cpDir.resolve("checkpoint-00000003.tmp"), new byte[]{1, 2, 3});
        }

        try (AolMessageLogStorage reopened = new AolMessageLogStorage(baseDir, options)) {
            RecoveryResult recovered = reopened.recover(QUEUE);
            assertThat(recovered.liveMessages())
                    .extracting(QueuedMessage::getQueueOffset)
                    .containsExactly(4L, 5L);
            recovered.liveMessages().forEach(m -> m.getPayload().release());
        }
    }

    @Test
    @DisplayName("checkpointAllDue triggers when stateBytesThreshold is reached and skips idle queues")
    void checkpointAllDueRespectsThreshold() throws IOException {
        CheckpointPolicy policy = new CheckpointPolicy(120L, 600_000L, 2, 30L, false);
        AolStorageOptions options = smallSegmentOptions(new NettyPayloadAllocator(32), policy);

        try (AolMessageLogStorage storage = new AolMessageLogStorage(baseDir, options)) {
            for (int i = 0; i < 4; i++) {
                storage.append(QUEUE, msg(i + 1L, 64));
            }
            // No state events yet -> should skip
            assertThat(storage.checkpointAllDue()).isZero();

            for (long off = 0; off < 4; off++) {
                storage.acknowledge(QUEUE, off);
            }
            // State journal now > 120 bytes -> due
            assertThat(storage.checkpointAllDue()).isEqualTo(1);
            // No new state events since checkpoint -> skip
            assertThat(storage.checkpointAllDue()).isZero();
        }
    }

    private static AolStorageOptions smallSegmentOptions(NettyPayloadAllocator allocator, CheckpointPolicy cpPolicy) {
        return AolStorageOptions.defaults()
                .withSyncAck(true)
                .withDataRolloverPolicy(new SegmentRolloverPolicy(400L, 4096))
                .withStateRolloverPolicy(new StateJournalRolloverPolicy(104L))
                .withPayloadAllocator(allocator)
                .withCheckpointPolicy(cpPolicy);
    }

    private static List<String> listFiles(Path dir, String suffix) throws IOException {
        try (Stream<Path> stream = Files.list(dir)) {
            return stream.map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(suffix))
                    .sorted()
                    .toList();
        }
    }

    private static QueuedMessage msg(long id, int payloadBytes) {
        return new QueuedMessage(id, new byte[payloadBytes], Map.of(), "rk", 1_700_000_000_000L, false, 0);
    }
}
