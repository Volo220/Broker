package com.volo.broker.persistence.aol.checkpoint;

/**
 * Triggers and retention policy for queue checkpoints.
 */
public record CheckpointPolicy(
        long stateBytesThreshold,
        long intervalMillis,
        int maxRetainedSnapshots,
        long checkPeriodSeconds,
        boolean checkpointOnClose
) {
    public static final long DEFAULT_STATE_BYTES_THRESHOLD = 64L * 1024 * 1024;
    public static final long DEFAULT_INTERVAL_MILLIS = 300_000L;
    public static final int DEFAULT_MAX_RETAINED_SNAPSHOTS = 2;
    public static final long DEFAULT_CHECK_PERIOD_SECONDS = 30L;

    public static final CheckpointPolicy DEFAULT = new CheckpointPolicy(
            DEFAULT_STATE_BYTES_THRESHOLD,
            DEFAULT_INTERVAL_MILLIS,
            DEFAULT_MAX_RETAINED_SNAPSHOTS,
            DEFAULT_CHECK_PERIOD_SECONDS,
            false
    );

    public CheckpointPolicy {
        if (stateBytesThreshold <= 0) {
            throw new IllegalArgumentException("stateBytesThreshold must be > 0, got: " + stateBytesThreshold);
        }
        if (intervalMillis <= 0) {
            throw new IllegalArgumentException("intervalMillis must be > 0, got: " + intervalMillis);
        }
        if (maxRetainedSnapshots < 1) {
            throw new IllegalArgumentException("maxRetainedSnapshots must be >= 1, got: " + maxRetainedSnapshots);
        }
        if (checkPeriodSeconds < 1) {
            throw new IllegalArgumentException("checkPeriodSeconds must be >= 1, got: " + checkPeriodSeconds);
        }
    }

    public boolean isDue(long stateJournalBytes, long elapsedMillis) {
        return stateJournalBytes >= stateBytesThreshold || elapsedMillis >= intervalMillis;
    }
}
