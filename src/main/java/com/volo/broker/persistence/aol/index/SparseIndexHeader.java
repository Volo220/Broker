package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.Crc32cChecksum;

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
    public static final int SIZE = 32;
    private static final int CRC_COVERED_BYTES = SIZE - Integer.BYTES;

    public SparseIndexHeader {
        if (indexInterval < 1) {
            throw new IllegalArgumentException("indexInterval must be >= 1, got: " + indexInterval);
        }
    }

    public ByteBuffer encode() {
        ByteBuffer buf = ByteBuffer.allocate(SIZE);
        buf.putInt(MAGIC);
        buf.putShort(version);
        buf.putShort(flags);
        buf.putLong(baseOffset);
        buf.putInt(indexInterval);
        buf.putLong(0L); // reserved
        int crc = Crc32cChecksum.compute(buf.slice(0, CRC_COVERED_BYTES));
        buf.putInt(crc);
        buf.flip();
        return buf.asReadOnlyBuffer();
    }

    public static SparseIndexHeader decode(ByteBuffer buf) {
        if (buf.remaining() < SIZE) {
            throw new CodecException(
                    "SparseIndexHeader requires %d bytes, got %d".formatted(SIZE, buf.remaining()));
        }
        int start = buf.position();
        ByteBuffer crcRegion = buf.slice(start, CRC_COVERED_BYTES);

        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new CodecException("Invalid SparseIndexHeader magic: 0x%08X".formatted(magic));
        }
        short version = buf.getShort();
        if (version != CURRENT_VERSION) {
            throw new CodecException.UnsupportedVersionException((byte) version);
        }
        short flags = buf.getShort();
        long baseOffset = buf.getLong();
        int indexInterval = buf.getInt();
        buf.getLong(); // reserved
        int storedCrc = buf.getInt();

        int computedCrc = Crc32cChecksum.compute(crcRegion);
        if (storedCrc != computedCrc) {
            throw new CodecException.ChecksumMismatchException(baseOffset, storedCrc, computedCrc);
        }
        if (indexInterval < 1) {
            throw new CodecException("Invalid SparseIndexHeader indexInterval: " + indexInterval);
        }
        return new SparseIndexHeader(version, flags, baseOffset, indexInterval);
    }
}
