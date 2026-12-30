package com.volo.broker.persistence.aol.codec;

import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Encodes and decodes fixed 32-byte CRC32C-protected AOL file headers.
 */
public final class BinaryHeader32Codec {

    public static final int SIZE = 32;
    private static final int CRC_COVERED_BYTES = SIZE - Integer.BYTES;

    public record LongMetaHeader(short version, short flags, long baseId, long metaLong) {}

    public record IntMetaHeader(short version, short flags, long baseId, int metaInt) {}

    private BinaryHeader32Codec() {}

    public static ByteBuffer encodeWithLongMeta(
            int magic, short version, short flags, long baseId, long metaLong
    ) {
        ByteBuffer buf = allocateAndWritePrefix(magic, version, flags, baseId);
        buf.putLong(metaLong);
        buf.putInt(0);
        return appendCrcAndFreeze(buf);
    }

    public static ByteBuffer encodeWithIntMeta(
            int magic, short version, short flags, long baseId, int metaInt
    ) {
        ByteBuffer buf = allocateAndWritePrefix(magic, version, flags, baseId);
        buf.putInt(metaInt);
        buf.putLong(0L);
        return appendCrcAndFreeze(buf);
    }

    public static LongMetaHeader decodeWithLongMeta(
            ByteBuffer buf, int expectedMagic, short expectedVersion, String headerName
    ) {
        ByteBuffer crcRegion = validateSizeAndSliceCrcRegion(buf, headerName);
        short version = readAndValidateMagicAndVersion(buf, expectedMagic, expectedVersion, headerName);
        short flags = buf.getShort();
        long baseId = buf.getLong();
        long metaLong = buf.getLong();
        buf.getInt(); // reserved
        verifyCrc(baseId, buf.getInt(), crcRegion);
        return new LongMetaHeader(version, flags, baseId, metaLong);
    }

    public static IntMetaHeader decodeWithIntMeta(
            ByteBuffer buf, int expectedMagic, short expectedVersion, String headerName
    ) {
        ByteBuffer crcRegion = validateSizeAndSliceCrcRegion(buf, headerName);
        short version = readAndValidateMagicAndVersion(buf, expectedMagic, expectedVersion, headerName);
        short flags = buf.getShort();
        long baseId = buf.getLong();
        int metaInt = buf.getInt();
        buf.getLong(); // reserved
        verifyCrc(baseId, buf.getInt(), crcRegion);
        return new IntMetaHeader(version, flags, baseId, metaInt);
    }

    private static ByteBuffer allocateAndWritePrefix(int magic, short version, short flags, long baseId) {
        ByteBuffer buf = ByteBuffer.allocate(SIZE);
        buf.putInt(magic).putShort(version).putShort(flags).putLong(baseId);
        return buf;
    }

    private static ByteBuffer appendCrcAndFreeze(ByteBuffer buf) {
        int crc = Crc32cChecksum.compute(buf.slice(0, CRC_COVERED_BYTES));
        buf.putInt(crc);
        buf.flip();
        return buf.asReadOnlyBuffer();
    }

    private static ByteBuffer validateSizeAndSliceCrcRegion(ByteBuffer buf, String headerName) {
        Objects.requireNonNull(buf, "buf must not be null");
        if (buf.remaining() < SIZE) {
            throw new CodecException("%s requires %d bytes, got %d".formatted(headerName, SIZE, buf.remaining()));
        }
        return buf.slice(buf.position(), CRC_COVERED_BYTES);
    }

    private static short readAndValidateMagicAndVersion(
            ByteBuffer buf, int expectedMagic, short expectedVersion, String headerName
    ) {
        int magic = buf.getInt();
        if (magic != expectedMagic) {
            throw new CodecException("Invalid %s magic: 0x%08X".formatted(headerName, magic));
        }
        short version = buf.getShort();
        if (version != expectedVersion) {
            throw new CodecException.UnsupportedVersionException((byte) version);
        }
        return version;
    }

    private static void verifyCrc(long baseId, int storedCrc, ByteBuffer crcRegion) {
        int computedCrc = Crc32cChecksum.compute(crcRegion);
        if (storedCrc != computedCrc) {
            throw new CodecException.ChecksumMismatchException(baseId, storedCrc, computedCrc);
        }
    }
}
