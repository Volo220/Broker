package com.volo.broker.persistence.aol.segment;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.DecodedRecord;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("QueueDataLog")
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
