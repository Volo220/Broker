package com.volo.broker.persistence.aol.segment;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.NettyLeakExtension;
import com.volo.broker.buffer.NettyPayloadAllocator;
import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.DecodedRecord;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("QueueDataLog")
@ExtendWith(NettyLeakExtension.class)
class QueueDataLogTest {

    @TempDir
    Path dataDir;

    private final DataRecordCodec codec = new DataRecordCodec();
    private final SegmentTailValidator tailValidator = new SegmentTailValidator(codec);

    @Test
    @DisplayName("first append creates 00000000000000000000.log with 32-byte SegmentHeader")
    void creates_initial_segment_with_header() throws IOException {
        try (QueueDataLog log = QueueDataLog.open(dataDir, SegmentRolloverPolicy.DEFAULT, codec, tailValidator)) {
            assertThat(log.nextOffset()).isZero();
            QueueDataLog.SegmentWriteResult res = log.append(msg(1, 32), 0L);

            assertThat(res.queueOffset()).isZero();
            assertThat(res.physicalPosition()).isEqualTo(SegmentHeader.SIZE);
            assertThat(res.sealedFile()).isNull();
            assertThat(Files.exists(dataDir.resolve("00000000000000000000.log"))).isTrue();
        }
    }

    @Test
    @DisplayName("rolls over to new segment when targetSegmentBytes is exceeded without splitting messages")
    void rolls_over_when_target_exceeded() throws IOException {
        // Header (32B) + 2 messages of ~180B each fits in 512B; 3rd triggers rollover
        SegmentRolloverPolicy policy = new SegmentRolloverPolicy(512L, 4096);
        try (QueueDataLog log = QueueDataLog.open(dataDir, policy, codec, tailValidator)) {
            QueueDataLog.SegmentWriteResult r0 = log.append(msg(1, 130), 0L);
            QueueDataLog.SegmentWriteResult r1 = log.append(msg(2, 130), 1L);
            QueueDataLog.SegmentWriteResult r2 = log.append(msg(3, 130), 2L);

            assertThat(r0.sealedFile()).isNull();
            assertThat(r1.sealedFile()).isNull();
            assertThat(r2.sealedFile()).isNotNull();
            assertThat(r2.sealedFile().path().getFileName().toString()).isEqualTo("00000000000000000000.log");
            assertThat(r2.writtenFile().path().getFileName().toString()).isEqualTo("00000000000000000002.log");
            assertThat(r2.physicalPosition()).isEqualTo(SegmentHeader.SIZE);
        }

        List<Long> files = listSegmentNames();
        assertThat(files).containsExactly(0L, 2L);
    }

    @Test
    @DisplayName("oversized message (> targetSegmentBytes, <= maxMessageBytes) gets its own immediately sealed segment")
    void oversized_message_gets_isolated_sealed_segment() throws IOException {
        SegmentRolloverPolicy policy = new SegmentRolloverPolicy(256L, 4096);
        try (QueueDataLog log = QueueDataLog.open(dataDir, policy, codec, tailValidator)) {
            QueueDataLog.SegmentWriteResult r0 = log.append(msg(1, 40), 0L);
            assertThat(r0.sealedFile()).isNull();

            // Oversized: ~550B > 256B target, <= 4096B max
            QueueDataLog.SegmentWriteResult r1 = log.append(msg(2, 500), 1L);
            assertThat(r1.sealedFile()).isNotNull();
            assertThat(r1.writtenFile().path().getFileName().toString()).isEqualTo("00000000000000000001.log");

            // Next normal message must go into a brand-new segment (offset 2)
            QueueDataLog.SegmentWriteResult r2 = log.append(msg(3, 40), 2L);
            assertThat(r2.writtenFile().path().getFileName().toString()).isEqualTo("00000000000000000002.log");
        }

        assertThat(listSegmentNames()).containsExactly(0L, 1L, 2L);
    }

    @Test
    @DisplayName("message exceeding maxMessageBytes throws CodecException before writing")
    void rejects_message_exceeding_max_message_bytes() throws IOException {
        SegmentRolloverPolicy policy = new SegmentRolloverPolicy(1024L, 128);
        try (QueueDataLog log = QueueDataLog.open(dataDir, policy, codec, tailValidator)) {
            assertThatThrownBy(() -> log.append(msg(1, 200), 0L))
                    .isInstanceOf(CodecException.class)
                    .hasMessageContaining("maxMessageBytes");

            assertThat(listSegmentNames()).isEmpty();
        }
    }

    @Test
    @DisplayName("recovery scans multiple sealed segments and truncates corrupt tail on active segment")
    void recovers_multiple_segments_and_truncates_active_tail() throws IOException {
        SegmentRolloverPolicy policy = new SegmentRolloverPolicy(300L, 4096);
        try (QueueDataLog log = QueueDataLog.open(dataDir, policy, codec, tailValidator)) {
            for (int i = 0; i < 6; i++) {
                log.append(msg(i + 1, 100), i);
            }
        }

        List<Long> names = listSegmentNames();
        assertThat(names.size()).isGreaterThanOrEqualTo(2);

        Path activeSegment = dataDir.resolve(DataSegment.formatFileName(names.getLast()));
        Files.write(activeSegment, new byte[]{0x00, 0x00, 0x00, 0x30, 0x7F, 0x7F}, StandardOpenOption.APPEND);

        try (QueueDataLog recovered = QueueDataLog.open(dataDir, policy, codec, tailValidator)) {
            assertThat(recovered.nextOffset()).isEqualTo(6L);
            List<Long> offsets = new ArrayList<>();
            recovered.scanAll(rec -> offsets.add(rec.queueOffset()));
            assertThat(offsets).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);

            QueueDataLog.SegmentWriteResult r6 = recovered.append(msg(7, 50), 6L);
            assertThat(r6.queueOffset()).isEqualTo(6L);
        }
    }

    @Test
    @DisplayName("deleteSegment removes sealed non-last segment and refuses to delete active or last segment")
    void delete_segment_enforces_safety_rules() throws IOException {
        SegmentRolloverPolicy policy = new SegmentRolloverPolicy(512L, 4096);
        try (QueueDataLog log = QueueDataLog.open(dataDir, policy, codec, tailValidator)) {
            log.append(msg(1, 130), 0L);
            log.append(msg(2, 130), 1L);
            log.append(msg(3, 130), 2L); // rolls to segment 2; segment 0 is sealed

            assertThat(log.lastSegmentBaseOffset()).isEqualTo(2L);
            assertThat(log.deleteSegment(2L)).isFalse(); // active / last segment protected
            assertThat(log.deleteSegment(99L)).isFalse(); // nonexistent
            assertThat(log.deleteSegment(0L)).isTrue(); // sealed non-last segment deleted

            assertThat(Files.exists(dataDir.resolve("00000000000000000000.log"))).isFalse();
            assertThat(Files.exists(dataDir.resolve("00000000000000000002.log"))).isTrue();
            assertThat(log.segmentCount()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("readByOffset finds first, middle, last, and missing offsets across rolled-over segments")
    void readByOffsetAcrossMultipleSegments() throws IOException {
        Path indexDir = dataDir.resolveSibling("index");
        SegmentRolloverPolicy rollover = new SegmentRolloverPolicy(512L, 4096);
        SparseIndexPolicy indexPolicy = new SparseIndexPolicy(3);

        try (QueueDataLog log = QueueDataLog.open(dataDir, indexDir, rollover, indexPolicy, codec, tailValidator)) {
            for (long i = 0; i < 15; i++) {
                log.append(msg(i, 100), i);
            }
            assertThat(log.segmentCount()).isGreaterThan(1);

            for (long target : List.of(0L, 1L, 5L, 7L, 14L)) {
                Optional<DecodedRecord> found = log.readByOffset(target);
                assertThat(found).isPresent();
                assertThat(found.get().queueOffset()).isEqualTo(target);
                assertThat(found.get().message().getMessageId()).isEqualTo(target);
                found.get().message().getPayload().release();
            }

            assertThat(log.readByOffset(-1L)).isEmpty();
            assertThat(log.readByOffset(15L)).isEmpty();
            assertThat(log.readByOffset(999L)).isEmpty();
        }
    }

    @Test
    @DisplayName("missing .idx is rebuilt on open() and readByOffset works identically")
    void rebuildsMissingIndexOnOpen() throws IOException {
        Path indexDir = dataDir.resolveSibling("index");
        SegmentRolloverPolicy rollover = new SegmentRolloverPolicy(512L, 4096);
        SparseIndexPolicy indexPolicy = new SparseIndexPolicy(2);

        try (QueueDataLog log = QueueDataLog.open(dataDir, indexDir, rollover, indexPolicy, codec, tailValidator)) {
            for (long i = 0; i < 10; i++) {
                log.append(msg(i, 80), i);
            }
        }

        // Delete all .idx files manually
        try (var stream = Files.list(indexDir)) {
            for (Path p : stream.toList()) {
                Files.deleteIfExists(p);
            }
        }

        try (QueueDataLog reopened = QueueDataLog.open(dataDir, indexDir, rollover, indexPolicy, codec, tailValidator)) {
            assertThat(Files.exists(indexDir.resolve("00000000000000000000.idx"))).isTrue();
            Optional<DecodedRecord> found = reopened.readByOffset(7L);
            assertThat(found).isPresent();
            assertThat(found.get().message().getMessageId()).isEqualTo(7L);
            found.get().message().getPayload().release();
        }
    }

    @Test
    @DisplayName("deleteSegment deletes both .log and .idx, and open() cleans orphan .idx/.idx.tmp")
    void deleteSegmentAndOrphanCleanupRemoveIndexFiles() throws IOException {
        Path indexDir = dataDir.resolveSibling("index");
        SegmentRolloverPolicy rollover = new SegmentRolloverPolicy(400L, 4096);
        SparseIndexPolicy indexPolicy = new SparseIndexPolicy(2);

        try (QueueDataLog log = QueueDataLog.open(dataDir, indexDir, rollover, indexPolicy, codec, tailValidator)) {
            for (long i = 0; i < 6; i++) {
                log.append(msg(i, 120), i);
            }
            assertThat(Files.exists(indexDir.resolve("00000000000000000000.idx"))).isTrue();
            assertThat(log.deleteSegment(0L)).isTrue();
            assertThat(Files.exists(dataDir.resolve("00000000000000000000.log"))).isFalse();
            assertThat(Files.exists(indexDir.resolve("00000000000000000000.idx"))).isFalse();
        }

        // Create orphan .idx and .idx.tmp without matching .log
        Path orphanIdx = indexDir.resolve("00000000000000099999.idx");
        Path orphanTmp = indexDir.resolve("00000000000000088888.idx.tmp");
        Files.writeString(orphanIdx, "orphan");
        Files.writeString(orphanTmp, "orphan-tmp");

        try (QueueDataLog reopened = QueueDataLog.open(dataDir, indexDir, rollover, indexPolicy, codec, tailValidator)) {
            assertThat(reopened.segmentCount()).isGreaterThanOrEqualTo(1);
            assertThat(Files.exists(orphanIdx)).isFalse();
            assertThat(Files.exists(orphanTmp)).isFalse();
        }
    }

    @Test
    @DisplayName("readByOffset with NettyPayloadAllocator leaks zero direct buffers when skipping records")
    void readByOffsetDoesNotLeakOffHeapBuffers() throws IOException {
        Path indexDir = dataDir.resolveSibling("index");
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16);
        DataRecordCodec nettyCodec = new DataRecordCodec(allocator);
        SegmentTailValidator nettyTailValidator = new SegmentTailValidator(nettyCodec);
        SparseIndexPolicy indexPolicy = new SparseIndexPolicy(4);

        try (QueueDataLog log = QueueDataLog.open(
                dataDir, indexDir, SegmentRolloverPolicy.DEFAULT, indexPolicy, nettyCodec, nettyTailValidator)) {
            for (long i = 0; i < 10; i++) {
                log.append(msg(i, 128), i);
            }

            // Offset 7 skips records 4, 5, 6 without decoding their payloads
            Optional<DecodedRecord> found = log.readByOffset(7L);
            assertThat(found).isPresent();
            assertThat(found.get().queueOffset()).isEqualTo(7L);
            assertThat(allocator.liveBuffers()).isEqualTo(1L);
            found.get().message().getPayload().release();
            assertThat(allocator.liveBuffers()).isZero();
        }
    }

    @Test
    @DisplayName("scanLiveRecords skips removed offsets without decoding payloads or leaking direct buffers")
    void scanLiveRecordsSkipsRemovedWithoutLeaks() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16);
        DataRecordCodec nettyCodec = new DataRecordCodec(allocator);
        SegmentTailValidator nettyTailValidator = new SegmentTailValidator(nettyCodec);

        try (QueueDataLog log = QueueDataLog.open(
                dataDir, SegmentRolloverPolicy.DEFAULT, nettyCodec, nettyTailValidator)) {
            for (long i = 0; i < 6; i++) {
                log.append(msg(i, 128), i);
            }
            DataSegment segment = log.segments().iterator().next();
            List<Long> liveOffsets = new ArrayList<>();
            segment.scanLiveRecords(nettyCodec, offset -> offset % 2 == 0, rec -> {
                liveOffsets.add(rec.queueOffset());
                rec.message().getPayload().release();
            });

            assertThat(liveOffsets).containsExactly(1L, 3L, 5L);
            assertThat(allocator.liveBuffers()).isZero();
        }
    }

    private List<Long> listSegmentNames() throws IOException {
        if (!Files.exists(dataDir)) {
            return List.of();
        }
        try (var stream = Files.list(dataDir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(n -> n.endsWith(".log"))
                    .map(n -> Long.parseLong(n.substring(0, n.length() - 4)))
                    .sorted()
                    .toList();
        }
    }

    private static QueuedMessage msg(long id, int payloadBytes) {
        return new QueuedMessage(id, new byte[payloadBytes], Map.of(), "rk", 1_700_000_000_000L, false, 0);
    }
}
