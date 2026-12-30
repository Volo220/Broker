package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.BinaryHeader32Codec;

import java.nio.ByteBuffer;

/**
 * Fixed 32-byte header written at offset 0 of every AOL state journal segment file.
 *
 * <pre>
 * [0..3]   magic        (int, = 0x414F4C53)
 * [4..5]   version      (short, current = 1)
 * [6..7]   flags        (short)
 * [8..15]  baseStateSeq (long)
 * [16..23] createdAt    (long, epoch millis)
 * [24..27] reserved     (int, 0)
 * [28..31] crc32c       (int, covers bytes [0..27])
 * </pre>
 */
public record StateSegmentHeader(short version, short flags, long baseStateSeq, long createdAt) {

    public static final int MAGIC = 0x414F4C53;
    public static final short CURRENT_VERSION = 1;
    public static final int SIZE = BinaryHeader32Codec.SIZE;

    public ByteBuffer encode() {
        return BinaryHeader32Codec.encodeWithLongMeta(MAGIC, version, flags, baseStateSeq, createdAt);
    }

    public static StateSegmentHeader decode(ByteBuffer buf) {
        var h = BinaryHeader32Codec.decodeWithLongMeta(buf, MAGIC, CURRENT_VERSION, "StateSegmentHeader");
        return new StateSegmentHeader(h.version(), h.flags(), h.baseId(), h.metaLong());
    }
}
