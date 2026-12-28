package com.volo.broker.persistence.aol.index;

/**
 * Policy controlling how frequently sparse index entries are recorded per data segment.
 */
public record SparseIndexPolicy(int indexIntervalRecords) {

    public static final SparseIndexPolicy DEFAULT = new SparseIndexPolicy(64);

    public SparseIndexPolicy {
        if (indexIntervalRecords < 1) {
            throw new IllegalArgumentException(
                    "indexIntervalRecords must be >= 1, got: " + indexIntervalRecords);
        }
    }
}
