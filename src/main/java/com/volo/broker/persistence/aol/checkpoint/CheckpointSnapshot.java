package com.volo.broker.persistence.aol.checkpoint;

import java.util.List;
import java.util.Objects;

/**
 * Immutable point-in-time snapshot of a queue's AOL state at {@code lastAppliedStateSeq}.
 */
public record CheckpointSnapshot(
        short version,
        long generation,
        long timestampMillis,
        long lastAppliedStateSeq,
        long nextQueueOffset,
        List<SegmentSnapshot> segments
) {
    public static final short CURRENT_VERSION = 1;

    public CheckpointSnapshot {
        if (version <= 0) {
            throw new IllegalArgumentException("version must be > 0, got: " + version);
        }
        if (generation < 1L) {
            throw new IllegalArgumentException("generation must be >= 1, got: " + generation);
        }
        if (lastAppliedStateSeq < -1L) {
            throw new IllegalArgumentException("lastAppliedStateSeq must be >= -1, got: " + lastAppliedStateSeq);
        }
        if (nextQueueOffset < 0L) {
            throw new IllegalArgumentException("nextQueueOffset must be >= 0, got: " + nextQueueOffset);
        }
        Objects.requireNonNull(segments, "segments must not be null");
        segments = List.copyOf(segments);
    }

    public static CheckpointSnapshot of(
            long generation,
            long timestampMillis,
            long lastAppliedStateSeq,
            long nextQueueOffset,
            List<SegmentSnapshot> segments
    ) {
        return new CheckpointSnapshot(
                CURRENT_VERSION, generation, timestampMillis, lastAppliedStateSeq, nextQueueOffset, segments);
    }
}
