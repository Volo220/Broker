package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.checkpoint.SegmentSnapshot;

import java.util.BitSet;

/**
 * Tracks live vs removed message offsets for a single data segment using a compact {@link BitSet}.
 */
public final class SegmentState {

    private final long baseOffset;
    private long lastOffset;
    private boolean sealed;
    private final BitSet removedBitmap;
    private int liveCount;

    public SegmentState(long baseOffset, boolean sealed) {
        this(baseOffset, baseOffset - 1L, sealed, 0, new BitSet());
    }

    private SegmentState(long baseOffset, long lastOffset, boolean sealed, int liveCount, BitSet removedBitmap) {
        if (baseOffset < 0) {
            throw new IllegalArgumentException("baseOffset must be >= 0, got: " + baseOffset);
        }
        this.baseOffset = baseOffset;
        this.lastOffset = lastOffset;
        this.sealed = sealed;
        this.liveCount = liveCount;
        this.removedBitmap = removedBitmap;
    }

    public static SegmentState fromSnapshot(SegmentSnapshot snapshot, boolean sealed) {
        BitSet bitmap = BitSet.valueOf(snapshot.removedBitmapBytes());
        return new SegmentState(snapshot.baseOffset(), snapshot.lastOffset(), sealed, snapshot.liveCount(), bitmap);
    }

    public SegmentSnapshot toSnapshot() {
        return new SegmentSnapshot(baseOffset, lastOffset, liveCount, sealed, removedBitmap.toByteArray());
    }

    public boolean isRemoved(long queueOffset) {
        if (queueOffset < baseOffset) {
            return false;
        }
        return removedBitmap.get(toBitIndex(queueOffset));
    }

    public void markRemovedDuringDeltaReplay(long queueOffset, long checkpointLastOffset) {
        if (queueOffset <= checkpointLastOffset) {
            markRemoved(queueOffset);
        } else {
            markRemovedDuringReplay(queueOffset);
        }
    }

    public void onMessageAppended(long queueOffset) {
        int index = toBitIndex(queueOffset);
        if (queueOffset > lastOffset) {
            lastOffset = queueOffset;
        }
        if (!removedBitmap.get(index)) {
            liveCount++;
        }
    }

    public void markRemovedDuringReplay(long queueOffset) {
        int index = toBitIndex(queueOffset);
        removedBitmap.set(index);
    }

    /**
     * Classifies a message scanned during recovery.
     *
     * @return {@code true} if the message is live, {@code false} if already removed in the state journal
     */
    public boolean registerRecoveredMessage(long queueOffset) {
        int index = toBitIndex(queueOffset);
        if (queueOffset > lastOffset) {
            lastOffset = queueOffset;
        }
        if (removedBitmap.get(index)) {
            return false;
        }
        liveCount++;
        return true;
    }

    /**
     * Marks an offset as removed after the corresponding state record is committed to disk.
     *
     * @return {@code true} if the state changed from live to removed, {@code false} if already removed
     */
    public boolean markRemoved(long queueOffset) {
        if (queueOffset < baseOffset) {
            return false;
        }
        int index = toBitIndex(queueOffset);
        if (removedBitmap.get(index)) {
            return false;
        }
        removedBitmap.set(index);
        if (liveCount > 0) {
            liveCount--;
        }
        return true;
    }

    public void seal() {
        this.sealed = true;
    }

    public boolean isSealed() {
        return sealed;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long lastOffset() {
        return lastOffset;
    }

    public int liveCount() {
        return liveCount;
    }

    public boolean isReclaimable() {
        return sealed && liveCount == 0;
    }

    private int toBitIndex(long queueOffset) {
        long delta = queueOffset - baseOffset;
        if (delta < 0 || delta > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "queueOffset %d out of bitmap range for segment baseOffset %d".formatted(queueOffset, baseOffset));
        }
        return (int) delta;
    }
}
