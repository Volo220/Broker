package com.volo.broker.persistence.aol.state;

/**
 * Policy controlling when an active state journal segment rolls over to a new file.
 */
public record StateJournalRolloverPolicy(long targetSegmentBytes) {

    public static final long DEFAULT_TARGET_SEGMENT_BYTES = 16L * 1024 * 1024; // 16 MiB
    public static final StateJournalRolloverPolicy DEFAULT =
            new StateJournalRolloverPolicy(DEFAULT_TARGET_SEGMENT_BYTES);

    private static final long MIN_TARGET_BYTES = StateSegmentHeader.SIZE + StateRecordCodec.RECORD_SIZE;

    public StateJournalRolloverPolicy {
        if (targetSegmentBytes < MIN_TARGET_BYTES) {
            throw new IllegalArgumentException(
                    "targetSegmentBytes must be >= %d, got: %d".formatted(MIN_TARGET_BYTES, targetSegmentBytes));
        }
    }
}
