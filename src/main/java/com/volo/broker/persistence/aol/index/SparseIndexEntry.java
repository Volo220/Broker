package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.segment.SegmentHeader;

import java.nio.ByteBuffer;

/**
 * Fixed 16-byte sparse index entry mapping a {@code queueOffset} to its physical byte
 * position inside the corresponding {@code .log} data segment.
 */
public record SparseIndexEntry(long queueOffset, long physicalPosition) {

    public static final int SIZE = Long.BYTES * 2;

    public SparseIndexEntry {
        if (queueOffset < 0) {
            throw new IllegalArgumentException("queueOffset must be >= 0, got: " + queueOffset);
        }
        if (physicalPosition < SegmentHeader.SIZE) {
            throw new IllegalArgumentException(
                    "physicalPosition must be >= %d, got: %d".formatted(SegmentHeader.SIZE, physicalPosition));
        }
    }

    public ByteBuffer encode() {
        ByteBuffer buf = ByteBuffer.allocate(SIZE);
        buf.putLong(queueOffset);
        buf.putLong(physicalPosition);
        buf.flip();
        return buf.asReadOnlyBuffer();
    }

    public static SparseIndexEntry decode(ByteBuffer buf) {
        return new SparseIndexEntry(buf.getLong(), buf.getLong());
    }
}
