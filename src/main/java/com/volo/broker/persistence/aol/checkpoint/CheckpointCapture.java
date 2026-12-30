package com.volo.broker.persistence.aol.checkpoint;

import java.util.List;
import java.util.Objects;

/**
 * Consistent in-memory state snapshot captured on the writer thread after a durability barrier.
 */
public record CheckpointCapture(
        long lastAppliedStateSeq,
        long nextQueueOffset,
        long stateJournalBytes,
        List<SegmentSnapshot> segments
) {
    public CheckpointCapture {
        if (lastAppliedStateSeq < -1L) {
            throw new IllegalArgumentException("lastAppliedStateSeq must be >= -1");
        }
        if (nextQueueOffset < 0L) {
            throw new IllegalArgumentException("nextQueueOffset must be >= 0");
        }
        if (stateJournalBytes < 0L) {
            throw new IllegalArgumentException("stateJournalBytes must be >= 0");
        }
        Objects.requireNonNull(segments, "segments");
        segments = List.copyOf(segments);
    }
}
