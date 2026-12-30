package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.codec.BinaryHeader32Codec;
import com.volo.broker.persistence.aol.codec.CodecException;

import java.nio.ByteBuffer;

/**
 * Fixed 32-byte header written at offset 0 of every {@code %020d.idx} sparse index file.
 *
 * <pre>
 * [0..3]   magic         (int, = 0x414F4C49)
 * [4..5]   version       (short, current = 1)
 * [6..7]   flags         (short, 0)
 * [8..15]  baseOffset    (long)
 * [16..19] indexInterval (int, >= 1)
 * [20..27] reserved      (long, 0)
 * [28..31] crc32c        (int, covers bytes [0..27])
 * </pre>
 */
public record SparseIndexHeader(short version, short flags, long baseOffset, int indexInterval) {

    public static final int MAGIC = 0x414F4C49;
    public static final short CURRENT_VERSION = 1;
    public static final int SIZE = BinaryHeader32Codec.SIZE;

    public SparseIndexHeader {
        if (indexInterval < 1) {
            throw new IllegalArgumentException("indexInterval must be >= 1, got: " + indexInterval);
        }
    }

    public ByteBuffer encode() {
        return BinaryHeader32Codec.encodeWithIntMeta(MAGIC, version, flags, baseOffset, indexInterval);
    }

    public static SparseIndexHeader decode(ByteBuffer buf) {
        var h = BinaryHeader32Codec.decodeWithIntMeta(buf, MAGIC, CURRENT_VERSION, "SparseIndexHeader");
        if (h.metaInt() < 1) {
            throw new CodecException("Invalid SparseIndexHeader indexInterval: " + h.metaInt());
        }
        return new SparseIndexHeader(h.version(), h.flags(), h.baseId(), h.metaInt());
    }
}
