package com.volo.broker.persistence.aol.codec;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * Computes CRC32C checksums over byte arrays and {@link ByteBuffer} slices.
 */
public final class Crc32cChecksum {

    private Crc32cChecksum() {}

    public static int compute(byte[] buf, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(buf, offset, length);
        return (int) crc.getValue();
    }

    public static int compute(ByteBuffer buf) {
        CRC32C crc = new CRC32C();
        crc.update(buf.duplicate());
        return (int) crc.getValue();
    }

    public static int compute(ByteBuffer... buffers) {
        CRC32C crc = new CRC32C();
        for (ByteBuffer buf : buffers) {
            if (buf != null && buf.hasRemaining()) {
                crc.update(buf.duplicate());
            }
        }
        return (int) crc.getValue();
    }
}
