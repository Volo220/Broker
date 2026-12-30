package com.volo.broker.persistence.aol.state;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("QueueSegmentStateTracker")
class QueueSegmentStateTrackerTest {

    @Test
    @DisplayName("tracks liveCount with bitmap and marks sealed empty segment reclaimable")
    void marks_sealed_empty_segment_reclaimable() {
        QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
        tracker.registerSegment(0L, false);
        tracker.onMessageAppended(0L, 0L);
        tracker.onMessageAppended(0L, 1L);
        tracker.onSegmentSealed(0L);

        tracker.registerSegment(2L, false);
        tracker.onMessageAppended(2L, 2L);

        assertThat(tracker.markRemoved(0L)).isEmpty();
        OptionalLong reclaimable = tracker.markRemoved(1L);
        assertThat(reclaimable).hasValue(0L);

        List<Long> candidates = tracker.findReclaimableSegments(2L);
        assertThat(candidates).containsExactly(0L);

        tracker.removeSegment(0L);
        assertThat(tracker.findReclaimableSegments(2L)).isEmpty();
    }

    @Test
    @DisplayName("duplicate ACK is idempotent and does not corrupt liveCount")
    void duplicate_ack_is_idempotent() {
        QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
        tracker.registerSegment(0L, true);
        tracker.onMessageAppended(0L, 0L);
        tracker.onMessageAppended(0L, 1L);

        assertThat(tracker.markRemoved(0L)).isEmpty();
        assertThat(tracker.markRemoved(0L)).isEmpty(); // duplicate
        assertThat(tracker.segmentState(0L).liveCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("stale ACK for already deleted segment is safely ignored")
    void stale_ack_is_ignored() {
        QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
        tracker.registerSegment(100L, false);
        tracker.onMessageAppended(100L, 100L);

        tracker.markRemovedDuringReplay(50L);
        assertThat(tracker.markRemoved(50L)).isEmpty();
        assertThat(tracker.segmentState(100L).liveCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("never returns active segment or protected last sealed segment as reclaimable")
    void protects_active_and_last_segment() {
        QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
        tracker.registerSegment(0L, true);
        tracker.onMessageAppended(0L, 0L);
        tracker.markRemoved(0L);

        // Even though segment 0 is sealed and liveCount == 0, it is protected when it is the last segment
        assertThat(tracker.findReclaimableSegments(0L)).isEmpty();

        tracker.registerSegment(1L, false);
        tracker.onMessageAppended(1L, 1L);
        tracker.markRemoved(1L);

        // Segment 1 is active (not sealed) and protected; only segment 0 is reclaimable
        assertThat(tracker.findReclaimableSegments(1L)).containsExactly(0L);
    }

    @Test
    @DisplayName("replay followed by data scan identifies live vs removed messages accurately")
    void replay_and_scan_classify_messages() {
        QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
        tracker.registerSegment(0L, true);
        tracker.registerSegment(3L, false);

        tracker.markRemovedDuringReplay(0L);
        tracker.markRemovedDuringReplay(2L);
        tracker.markRemovedDuringReplay(3L);

        assertThat(tracker.registerRecoveredMessage(0L, 0L)).isFalse();
        assertThat(tracker.registerRecoveredMessage(0L, 1L)).isTrue();
        assertThat(tracker.registerRecoveredMessage(0L, 2L)).isFalse();
        assertThat(tracker.registerRecoveredMessage(3L, 3L)).isFalse();
        assertThat(tracker.registerRecoveredMessage(3L, 4L)).isTrue();

        assertThat(tracker.segmentState(0L).liveCount()).isEqualTo(1);
        assertThat(tracker.segmentState(3L).liveCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("restores from snapshot and applies delta removals accurately")
    void restores_from_snapshot_and_applies_delta_replay() {
        QueueSegmentStateTracker original = new QueueSegmentStateTracker();
        original.registerSegment(0L, true);
        original.onMessageAppended(0L, 0L);
        original.onMessageAppended(0L, 1L);
        original.onMessageAppended(0L, 2L);
        original.markRemoved(0L);

        original.registerSegment(3L, false);
        original.onMessageAppended(3L, 3L);
        original.onMessageAppended(3L, 4L);

        var snapshots = original.snapshotAll();
        assertThat(snapshots).hasSize(2);

        QueueSegmentStateTracker restored = new QueueSegmentStateTracker();
        java.util.Map<Long, Long> checkpointLastOffsets = new java.util.HashMap<>();
        for (var snap : snapshots) {
            restored.restoreSegment(snap, snap.sealed());
            checkpointLastOffsets.put(snap.baseOffset(), snap.lastOffset());
        }

        // Delta replay: offset 1 (<= checkpoint lastOffset) and offset 5 (> checkpoint lastOffset)
        restored.markRemovedDuringDeltaReplay(1L, checkpointLastOffsets);
        restored.markRemovedDuringDeltaReplay(5L, checkpointLastOffsets);

        assertThat(restored.segmentState(0L).liveCount()).isEqualTo(1);
        assertThat(restored.segmentState(0L).isRemoved(0L)).isTrue();
        assertThat(restored.segmentState(0L).isRemoved(1L)).isTrue();
        assertThat(restored.segmentState(0L).isRemoved(2L)).isFalse();

        assertThat(restored.segmentState(3L).liveCount()).isEqualTo(2);
        assertThat(restored.registerRecoveredMessage(3L, 5L)).isFalse();
        assertThat(restored.registerRecoveredMessage(3L, 6L)).isTrue();
        assertThat(restored.segmentState(3L).liveCount()).isEqualTo(3);
    }
}
