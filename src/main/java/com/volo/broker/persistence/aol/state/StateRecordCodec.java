package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.Crc32cChecksum;

import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Encodes and decodes fixed 36-byte {@link StateRecord} frames with CRC32C integrity.
 *
 * <pre>
 * [0..3]   recordLength (int, always 32)
 * [4]      version      (byte, current = 1)
 * [5]      opType       (byte, 1 = ACK, 2 = DROP)
 * [6..7]   flags        (short, 0)
 * [8..15]  stateSeq     (long)
 * [16..23] queueOffset  (long)
 * [24..31] timestamp    (long, epoch millis)
 * [32..35] crc32c       (int, covers bytes [4..31])
 * </pre>
 */
public final class StateRecordCodec {

    public static final int RECORD_SIZE = 36;
    public static final int RECORD_BODY_AND_CRC_LENGTH = RECORD_SIZE - Integer.BYTES; // 32
    public static final byte CURRENT_VERSION = 1;

    private static final int CRC_REGION_OFFSET = Integer.BYTES; // 4
    private static final int CRC_REGION_LENGTH = 28; // [4..31]

    public ByteBuffer encode(StateRecord record) {
        Objects.requireNonNull(record, "record must not be null");
        ByteBuffer buf = ByteBuffer.allocate(RECORD_SIZE);
        buf.putInt(RECORD_BODY_AND_CRC_LENGTH);
        buf.put(CURRENT_VERSION);
        buf.put(record.opType().code());
        buf.putShort((short) 0); // flags
        buf.putLong(record.stateSeq());
        buf.putLong(record.queueOffset());
        buf.putLong(record.timestamp());
        int crc = Crc32cChecksum.compute(buf.slice(CRC_REGION_OFFSET, CRC_REGION_LENGTH));
        buf.putInt(crc);
        buf.flip();
        return buf.asReadOnlyBuffer();
    }

    public StateRecord decode(ByteBuffer buf) {
        Objects.requireNonNull(buf, "buf must not be null");
        if (buf.remaining() < RECORD_SIZE) {
            throw new CodecException("StateRecord requires %d bytes, got %d".formatted(RECORD_SIZE, buf.remaining()));
        }
        int start = buf.position();
        ByteBuffer crcRegion = buf.slice(start + CRC_REGION_OFFSET, CRC_REGION_LENGTH);

        int recordLength = buf.getInt();
        if (recordLength != RECORD_BODY_AND_CRC_LENGTH) {
            throw new CodecException("Invalid StateRecord recordLength: expected %d, got %d"
                    .formatted(RECORD_BODY_AND_CRC_LENGTH, recordLength));
        }

        byte version = buf.get();
        if (version != CURRENT_VERSION) {
            throw new CodecException.UnsupportedVersionException(version);
        }

        StateOpType opType = StateOpType.fromCode(buf.get());
        buf.getShort(); // flags
        long stateSeq = buf.getLong();
        long queueOffset = buf.getLong();
        long timestamp = buf.getLong();
        int storedCrc = buf.getInt();

        int computedCrc = Crc32cChecksum.compute(crcRegion);
        if (storedCrc != computedCrc) {
            throw new CodecException.ChecksumMismatchException(queueOffset, storedCrc, computedCrc);
        }

        return new StateRecord(stateSeq, opType, queueOffset, timestamp);
    }
}
