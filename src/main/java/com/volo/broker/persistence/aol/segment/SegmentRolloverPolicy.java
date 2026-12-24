package com.volo.broker.persistence.aol.segment;

/**
 * Rollover and size constraints for segmented AOL data log files.
 */
public record SegmentRolloverPolicy(long targetSegmentBytes, int maxMessageBytes) {

    public static final long DEFAULT_TARGET_SEGMENT_BYTES = 256L * 1024 * 1024; // 256 MiB
    public static final int DEFAULT_MAX_MESSAGE_BYTES = 64 * 1024 * 1024;       // 64 MiB

    public static final SegmentRolloverPolicy DEFAULT =
            new SegmentRolloverPolicy(DEFAULT_TARGET_SEGMENT_BYTES, DEFAULT_MAX_MESSAGE_BYTES);

    public SegmentRolloverPolicy {
        if (targetSegmentBytes <= SegmentHeader.SIZE) {
            throw new IllegalArgumentException(
                    "targetSegmentBytes must be > %d, got %d".formatted(SegmentHeader.SIZE, targetSegmentBytes));
        }
        if (maxMessageBytes <= 0) {
            throw new IllegalArgumentException("maxMessageBytes must be > 0, got " + maxMessageBytes);
        }
    }
}
