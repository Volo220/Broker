package com.volo.broker.persistence.aol.state;

import java.util.Objects;

/**
 * Immutable representation of a single framed entry in {@code state/*.state}.
 */
public record StateRecord(
        long stateSeq,
        StateOpType opType,
        long queueOffset,
        long timestamp
) {
    public StateRecord {
        if (stateSeq < 0) {
            throw new IllegalArgumentException("stateSeq must be >= 0, got: " + stateSeq);
        }
        Objects.requireNonNull(opType, "opType must not be null");
        if (queueOffset < 0) {
            throw new IllegalArgumentException("queueOffset must be >= 0, got: " + queueOffset);
        }
    }
}
