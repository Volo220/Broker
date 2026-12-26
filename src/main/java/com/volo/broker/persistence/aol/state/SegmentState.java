package com.volo.broker.persistence.aol.state;

import java.util.BitSet;

/**
 * Tracks live vs removed message offsets for a single data segment using a compact {@link BitSet}.
 */
public final class SegmentState {

    private final long baseOffset;
    private long lastOffset;
    private boolean sealed;
    private final BitSet removedBitmap = new BitSet();
    private int liveCount;

    public SegmentState(long baseOffset, boolean sealed) {
        if (baseOffset < 0) {
            throw new IllegalArgumentException("baseOffset must be >= 0, got: " + baseOffset);
        }
        this.baseOffset = baseOffset;
        this.lastOffset = baseOffset - 1L;
        this.sealed = sealed;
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
