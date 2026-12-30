package com.volo.broker.persistence.aol.segment;

import com.volo.broker.persistence.aol.codec.BinaryHeader32Codec;

import java.nio.ByteBuffer;

/**
 * Fixed 32-byte header written at offset 0 of every AOL data segment file.
 *
 * <pre>
 * [0..3]   magic      (int, "AOLD" = 0x414F4C44)
 * [4..5]   version    (short, current = 1)
 * [6..7]   flags      (short)
 * [8..15]  baseOffset (long)
 * [16..23] createdAt  (long, epoch millis)
 * [24..27] reserved   (int, 0)
 * [28..31] crc32c     (int, covers bytes [0..27])
 * </pre>
 */
public record SegmentHeader(short version, short flags, long baseOffset, long createdAt) {

    public static final int MAGIC = 0x414F4C44; // "AOLD"
    public static final short CURRENT_VERSION = 1;
    public static final int SIZE = BinaryHeader32Codec.SIZE;

    public ByteBuffer encode() {
        return BinaryHeader32Codec.encodeWithLongMeta(MAGIC, version, flags, baseOffset, createdAt);
    }

    public static SegmentHeader decode(ByteBuffer buf) {
        var h = BinaryHeader32Codec.decodeWithLongMeta(buf, MAGIC, CURRENT_VERSION, "SegmentHeader");
        return new SegmentHeader(h.version(), h.flags(), h.baseId(), h.metaLong());
    }
}
