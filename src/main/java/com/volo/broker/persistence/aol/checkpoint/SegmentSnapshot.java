package com.volo.broker.persistence.aol.checkpoint;

/**
 * Immutable snapshot of a single data segment's live/removed state.
 */
public record SegmentSnapshot(
        long baseOffset,
        long lastOffset,
        int liveCount,
        boolean sealed,
        byte[] removedBitmapBytes
) {
    public SegmentSnapshot {
        if (baseOffset < 0) {
            throw new IllegalArgumentException("baseOffset must be >= 0, got: " + baseOffset);
        }
        if (lastOffset < baseOffset - 1L) {
            throw new IllegalArgumentException(
                    "lastOffset %d must be >= baseOffset - 1 (%d)".formatted(lastOffset, baseOffset - 1L));
        }
        if (liveCount < 0) {
            throw new IllegalArgumentException("liveCount must be >= 0, got: " + liveCount);
        }
        removedBitmapBytes = removedBitmapBytes == null ? new byte[0] : removedBitmapBytes.clone();
    }

    @Override
    public byte[] removedBitmapBytes() {
        return removedBitmapBytes.clone();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof SegmentSnapshot other
                && baseOffset == other.baseOffset
                && lastOffset == other.lastOffset
                && liveCount == other.liveCount
                && sealed == other.sealed
                && java.util.Arrays.equals(removedBitmapBytes, other.removedBitmapBytes);
    }

    @Override
    public int hashCode() {
        int result = java.util.Objects.hash(baseOffset, lastOffset, liveCount, sealed);
        return 31 * result + java.util.Arrays.hashCode(removedBitmapBytes);
    }
}
