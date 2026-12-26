package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.Crc32cUtil;

import java.nio.ByteBuffer;

/**
 * Fixed 32-byte header written at offset 0 of every AOL state journal segment file.
 *
 * <pre>
 * [0..3]   magic        (int, "AOLS" = 0x414F4C53)
 * [4..5]   version      (short, current = 1)
 * [6..7]   flags        (short)
 * [8..15]  baseStateSeq (long)
 * [16..23] createdAt    (long, epoch millis)
 * [24..27] reserved     (int, 0)
 * [28..31] crc32c       (int, covers bytes [0..27])
 * </pre>
 */
public record StateSegmentHeader(short version, short flags, long baseStateSeq, long createdAt) {

    public static final int MAGIC = 0x414F4C53; // "AOLS"
    public static final short CURRENT_VERSION = 1;
    public static final int SIZE = 32;
    private static final int CRC_COVERED_BYTES = SIZE - Integer.BYTES;

    public ByteBuffer encode() {
        ByteBuffer buf = ByteBuffer.allocate(SIZE);
        buf.putInt(MAGIC);
        buf.putShort(version);
        buf.putShort(flags);
        buf.putLong(baseStateSeq);
        buf.putLong(createdAt);
        buf.putInt(0); // reserved
        int crc = Crc32cUtil.compute(buf.slice(0, CRC_COVERED_BYTES));
        buf.putInt(crc);
        buf.flip();
        return buf.asReadOnlyBuffer();
    }

    public static StateSegmentHeader decode(ByteBuffer buf) {
        if (buf.remaining() < SIZE) {
            throw new CodecException("StateSegmentHeader requires %d bytes, got %d".formatted(SIZE, buf.remaining()));
        }
        int start = buf.position();
        ByteBuffer crcRegion = buf.slice(start, CRC_COVERED_BYTES);

        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new CodecException("Invalid StateSegmentHeader magic: 0x%08X".formatted(magic));
        }
        short version = buf.getShort();
        if (version != CURRENT_VERSION) {
            throw new CodecException.UnsupportedVersionException((byte) version);
        }
        short flags = buf.getShort();
        long baseStateSeq = buf.getLong();
        long createdAt = buf.getLong();
        buf.getInt(); // reserved
        int storedCrc = buf.getInt();

        int computedCrc = Crc32cUtil.compute(crcRegion);
        if (storedCrc != computedCrc) {
            throw new CodecException.ChecksumMismatchException(baseStateSeq, storedCrc, computedCrc);
        }
        return new StateSegmentHeader(version, flags, baseStateSeq, createdAt);
    }
}
