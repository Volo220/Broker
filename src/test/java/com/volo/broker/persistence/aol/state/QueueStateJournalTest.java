package com.volo.broker.persistence.aol.state;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("QueueStateJournal")
class QueueStateJournalTest {

    @TempDir
    Path stateDir;

    private final StateRecordCodec codec = new StateRecordCodec();
    private final StateTailValidator tailValidator = new StateTailValidator(codec);

    @Test
    @DisplayName("first append creates 00000000000000000000.state with 32-byte header and assigns stateSeq=0")
    void creates_initial_state_segment() throws IOException {
        try (QueueStateJournal journal = QueueStateJournal.open(
                stateDir, StateJournalRolloverPolicy.DEFAULT, codec, tailValidator)) {
            assertThat(journal.nextStateSeq()).isZero();

            QueueStateJournal.StateWriteResult r0 = journal.append(StateOpType.ACK, 10L, 1000L);
            QueueStateJournal.StateWriteResult r1 = journal.append(StateOpType.DROP, 12L, 1001L);

            assertThat(r0.stateSeq()).isZero();
            assertThat(r0.sealedFile()).isNull();
            assertThat(r1.stateSeq()).isEqualTo(1L);
            assertThat(journal.nextStateSeq()).isEqualTo(2L);
            assertThat(Files.exists(stateDir.resolve("00000000000000000000.state"))).isTrue();
        }
    }

    @Test
    @DisplayName("rolls over to new state segment when targetSegmentBytes is exceeded")
    void rolls_over_when_target_exceeded() throws IOException {
        // Header (32B) + 2 records (2 * 36B = 72B) = 104B; 3rd record triggers rollover
        StateJournalRolloverPolicy policy = new StateJournalRolloverPolicy(104L);
        try (QueueStateJournal journal = QueueStateJournal.open(stateDir, policy, codec, tailValidator)) {
            QueueStateJournal.StateWriteResult r0 = journal.append(StateOpType.ACK, 0L, 100L);
            QueueStateJournal.StateWriteResult r1 = journal.append(StateOpType.ACK, 1L, 101L);
            QueueStateJournal.StateWriteResult r2 = journal.append(StateOpType.DROP, 2L, 102L);

            assertThat(r0.sealedFile()).isNull();
            assertThat(r1.sealedFile()).isNull();
            assertThat(r2.sealedFile()).isNotNull();
            assertThat(r2.sealedFile().path().getFileName().toString()).isEqualTo("00000000000000000000.state");
            assertThat(r2.writtenFile().path().getFileName().toString()).isEqualTo("00000000000000000002.state");
            assertThat(journal.segmentCount()).isEqualTo(2);
        }

        assertThat(listStateSegmentNames()).containsExactly(0L, 2L);
    }

    @Test
    @DisplayName("recovery replays all segments and supports replayAfter(stateSeq)")
    void replays_across_segments_and_after_seq() throws IOException {
        StateJournalRolloverPolicy policy = new StateJournalRolloverPolicy(104L);
        try (QueueStateJournal journal = QueueStateJournal.open(stateDir, policy, codec, tailValidator)) {
            for (int i = 0; i < 6; i++) {
                StateOpType op = (i % 2 == 0) ? StateOpType.ACK : StateOpType.DROP;
                journal.append(op, 100L + i, 2000L + i);
            }
        }

        try (QueueStateJournal recovered = QueueStateJournal.open(stateDir, policy, codec, tailValidator)) {
            assertThat(recovered.nextStateSeq()).isEqualTo(6L);

            List<StateRecord> all = new ArrayList<>();
            recovered.replayAll(all::add);
            assertThat(all).hasSize(6);
            assertThat(all).extracting(StateRecord::stateSeq).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);

            List<StateRecord> afterTwo = new ArrayList<>();
            recovered.replayAfter(2L, afterTwo::add);
            assertThat(afterTwo).extracting(StateRecord::stateSeq).containsExactly(3L, 4L, 5L);
        }
    }

    @Test
    @DisplayName("truncates corrupt partial record on active state segment tail during recovery")
    void truncates_corrupt_tail_on_open() throws IOException {
        StateJournalRolloverPolicy policy = new StateJournalRolloverPolicy(104L);
        try (QueueStateJournal journal = QueueStateJournal.open(stateDir, policy, codec, tailValidator)) {
            journal.append(StateOpType.ACK, 10L, 100L);
            journal.append(StateOpType.ACK, 11L, 101L);
            journal.append(StateOpType.ACK, 12L, 102L);
        }

        Path active = stateDir.resolve(StateJournalSegment.formatFileName(2L));
        long validSize = Files.size(active);
        Files.write(active, new byte[]{0x00, 0x00, 0x00, 0x20, 0x01, 0x01, 0x7F}, StandardOpenOption.APPEND);

        try (QueueStateJournal recovered = QueueStateJournal.open(stateDir, policy, codec, tailValidator)) {
            assertThat(Files.size(active)).isEqualTo(validSize);
            assertThat(recovered.nextStateSeq()).isEqualTo(3L);

            List<StateRecord> records = new ArrayList<>();
            recovered.replayAll(records::add);
            assertThat(records).extracting(StateRecord::queueOffset).containsExactly(10L, 11L, 12L);

            QueueStateJournal.StateWriteResult r3 = recovered.append(StateOpType.ACK, 13L, 103L);
            assertThat(r3.stateSeq()).isEqualTo(3L);
        }
    }

    @Test
    @DisplayName("deletes sealed state segments up to maxAppliedStateSeq without deleting active segment")
    void deletes_sealed_segments_up_to_seq() throws IOException {
        // Header (32B) + 2 records (2 * 36B = 72B) = 104B -> 2 records per segment
        StateJournalRolloverPolicy policy = new StateJournalRolloverPolicy(104L);
        try (QueueStateJournal journal = QueueStateJournal.open(stateDir, policy, codec, tailValidator)) {
            for (int i = 0; i < 6; i++) {
                journal.append(StateOpType.ACK, i, 1000L + i);
            }
            // Segments: [0..1], [2..3], [4..5 (active)]
            assertThat(journal.segmentCount()).isEqualTo(3);
            assertThat(journal.lastWrittenStateSeq()).isEqualTo(5L);
            assertThat(journal.totalSizeBytes()).isGreaterThan(0L);

            int deleted = journal.deleteSegmentsUpTo(2L);
            // Segment [0..1] has nextBaseSeq=2 <= 2+1; segment [2..3] has nextBaseSeq=4 > 3
            assertThat(deleted).isEqualTo(1);
            assertThat(listStateSegmentNames()).containsExactly(2L, 4L);

            // Even with maxAppliedStateSeq=5, active segment [4..5] is never deleted
            int deletedMore = journal.deleteSegmentsUpTo(5L);
            assertThat(deletedMore).isEqualTo(1);
            assertThat(listStateSegmentNames()).containsExactly(4L);
        }
    }

    private List<Long> listStateSegmentNames() throws IOException {
        try (var stream = Files.list(stateDir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(n -> n.endsWith(".state"))
                    .map(n -> Long.parseLong(n.substring(0, n.length() - 6)))
                    .sorted()
                    .toList();
        }
    }
}
