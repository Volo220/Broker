package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.checkpoint.SegmentSnapshot;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.OptionalLong;
import java.util.TreeMap;

/**
 * Maintains {@link SegmentState} bitmaps for all existing data segments of a single queue.
 */
public final class QueueSegmentStateTracker {

    private final NavigableMap<Long, SegmentState> segments = new TreeMap<>();

    public void registerSegment(long baseOffset, boolean sealed) {
        SegmentState state = segments.get(baseOffset);
        if (state == null) {
            segments.put(baseOffset, new SegmentState(baseOffset, sealed));
        } else if (sealed) {
            state.seal();
        }
    }

    public void onMessageAppended(long segmentBaseOffset, long queueOffset) {
        SegmentState state = segments.computeIfAbsent(segmentBaseOffset, b -> new SegmentState(b, false));
        state.onMessageAppended(queueOffset);
    }

    public void onSegmentSealed(long segmentBaseOffset) {
        SegmentState state = segments.get(segmentBaseOffset);
        if (state != null) {
            state.seal();
        }
    }

    public void markRemovedDuringReplay(long queueOffset) {
        Map.Entry<Long, SegmentState> entry = segments.floorEntry(queueOffset);
        if (entry == null) {
            return;
        }
        entry.getValue().markRemovedDuringReplay(queueOffset);
    }

    public boolean registerRecoveredMessage(long segmentBaseOffset, long queueOffset) {
        SegmentState state = segments.computeIfAbsent(segmentBaseOffset, b -> new SegmentState(b, false));
        return state.registerRecoveredMessage(queueOffset);
    }

    /**
     * Marks {@code queueOffset} as removed in the owning segment bitmap.
     *
     * @return the segment's {@code baseOffset} if it is now sealed with {@code liveCount == 0}
     */
    public OptionalLong markRemoved(long queueOffset) {
        Map.Entry<Long, SegmentState> entry = segments.floorEntry(queueOffset);
        if (entry == null) {
            return OptionalLong.empty();
        }
        SegmentState state = entry.getValue();
        state.markRemoved(queueOffset);
        return state.isReclaimable() ? OptionalLong.of(state.baseOffset()) : OptionalLong.empty();
    }

    /**
     * Returns base offsets of all sealed, empty segments except {@code protectedLastBaseOffset}.
     */
    public List<Long> findReclaimableSegments(long protectedLastBaseOffset) {
        List<Long> reclaimable = new ArrayList<>();
        for (SegmentState state : segments.values()) {
            if (state.isReclaimable() && state.baseOffset() != protectedLastBaseOffset) {
                reclaimable.add(state.baseOffset());
            }
        }
        return reclaimable;
    }

    public void removeSegment(long baseOffset) {
        segments.remove(baseOffset);
    }

    public List<SegmentSnapshot> snapshotAll() {
        List<SegmentSnapshot> snapshots = new ArrayList<>(segments.size());
        for (SegmentState state : segments.values()) {
            snapshots.add(state.toSnapshot());
        }
        return snapshots;
    }

    public void restoreSegment(SegmentSnapshot snapshot, boolean sealed) {
        segments.put(snapshot.baseOffset(), SegmentState.fromSnapshot(snapshot, sealed));
    }

    public void markRemovedDuringDeltaReplay(long queueOffset, Map<Long, Long> checkpointLastOffsets) {
        Map.Entry<Long, SegmentState> entry = segments.floorEntry(queueOffset);
        if (entry == null) {
            return;
        }
        long base = entry.getKey();
        long cpLastOffset = checkpointLastOffsets.getOrDefault(base, base - 1L);
        entry.getValue().markRemovedDuringDeltaReplay(queueOffset, cpLastOffset);
    }

    public SegmentState segmentState(long baseOffset) {
        return segments.get(baseOffset);
    }

    public int segmentCount() {
        return segments.size();
    }
}
