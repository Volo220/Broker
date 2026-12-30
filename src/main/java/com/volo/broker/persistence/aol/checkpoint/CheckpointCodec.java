package com.volo.broker.persistence.aol.checkpoint;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.Crc32cChecksum;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Binary codec for {@link CheckpointSnapshot} with end-to-end CRC32C validation.
 */
public final class CheckpointCodec {

    public static final int MAGIC = 0x414F4C43; // "AOLC"
    public static final int HEADER_SIZE = 44;
    public static final int SEGMENT_FIXED_SIZE = 25;
    public static final int TRAILER_SIZE = Integer.BYTES;

    public ByteBuffer encode(CheckpointSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        int totalSize = computeEncodedSize(snapshot);
        ByteBuffer buf = ByteBuffer.allocate(totalSize);
        writeHeader(buf, snapshot);
        for (SegmentSnapshot seg : snapshot.segments()) {
            writeSegment(buf, seg);
        }
        int crc = Crc32cChecksum.compute(buf.slice(0, totalSize - TRAILER_SIZE));
        buf.putInt(crc);
        buf.flip();
        return buf.asReadOnlyBuffer();
    }

    public CheckpointSnapshot decode(ByteBuffer source, long expectedGeneration) {
        Objects.requireNonNull(source, "source");
        ByteBuffer buf = source.slice();
        if (buf.remaining() < HEADER_SIZE + TRAILER_SIZE) {
            throw new CodecException("Checkpoint buffer too small: %d bytes".formatted(buf.remaining()));
        }
        verifyEndToEndCrc(buf, expectedGeneration);
        return readSnapshot(buf, expectedGeneration);
    }

    private static int computeEncodedSize(CheckpointSnapshot snapshot) {
        int size = HEADER_SIZE + TRAILER_SIZE;
        for (SegmentSnapshot seg : snapshot.segments()) {
            size += SEGMENT_FIXED_SIZE + seg.removedBitmapBytes().length;
        }
        return size;
    }

    private static void writeHeader(ByteBuffer buf, CheckpointSnapshot snapshot) {
        buf.putInt(MAGIC);
        buf.putShort(snapshot.version());
        buf.putShort((short) 0);
        buf.putLong(snapshot.generation());
        buf.putLong(snapshot.timestampMillis());
        buf.putLong(snapshot.lastAppliedStateSeq());
        buf.putLong(snapshot.nextQueueOffset());
        buf.putInt(snapshot.segments().size());
    }

    private static void writeSegment(ByteBuffer buf, SegmentSnapshot seg) {
        byte[] bitmap = seg.removedBitmapBytes();
        buf.putLong(seg.baseOffset());
        buf.putLong(seg.lastOffset());
        buf.putInt(seg.liveCount());
        buf.put((byte) (seg.sealed() ? 1 : 0));
        buf.putInt(bitmap.length);
        buf.put(bitmap);
    }

    private static void verifyEndToEndCrc(ByteBuffer buf, long expectedGeneration) {
        int total = buf.remaining();
        int crcOffset = total - TRAILER_SIZE;
        int computed = Crc32cChecksum.compute(buf.slice(0, crcOffset));
        int stored = buf.getInt(crcOffset);
        if (stored != computed) {
            throw new CodecException.ChecksumMismatchException(expectedGeneration, stored, computed);
        }
    }

    private static CheckpointSnapshot readSnapshot(ByteBuffer buf, long expectedGeneration) {
        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new CodecException("Invalid checkpoint magic: 0x%08X".formatted(magic));
        }
        short version = buf.getShort();
        if (version != CheckpointSnapshot.CURRENT_VERSION) {
            throw new CodecException.UnsupportedVersionException((byte) version);
        }
        buf.getShort(); // flags
        long generation = buf.getLong();
        if (generation != expectedGeneration) {
            throw new CodecException(
                    "Checkpoint generation %d does not match expected %d".formatted(generation, expectedGeneration));
        }
        long timestampMillis = buf.getLong();
        long lastAppliedStateSeq = buf.getLong();
        long nextQueueOffset = buf.getLong();
        int segmentCount = buf.getInt();
        if (segmentCount < 0 || segmentCount > (buf.remaining() - TRAILER_SIZE) / SEGMENT_FIXED_SIZE) {
            throw new CodecException("Invalid checkpoint segmentCount: " + segmentCount);
        }
        List<SegmentSnapshot> segments = readSegments(buf, segmentCount);
        if (buf.remaining() != TRAILER_SIZE) {
            throw new CodecException("Unexpected trailing bytes in checkpoint: " + buf.remaining());
        }
        return new CheckpointSnapshot(
                version, generation, timestampMillis, lastAppliedStateSeq, nextQueueOffset, segments);
    }

    private static List<SegmentSnapshot> readSegments(ByteBuffer buf, int segmentCount) {
        List<SegmentSnapshot> segments = new ArrayList<>(segmentCount);
        for (int i = 0; i < segmentCount; i++) {
            if (buf.remaining() < SEGMENT_FIXED_SIZE + TRAILER_SIZE) {
                throw new CodecException("Truncated segment entry in checkpoint at index " + i);
            }
            long baseOffset = buf.getLong();
            long lastOffset = buf.getLong();
            int liveCount = buf.getInt();
            boolean sealed = buf.get() != 0;
            int bitmapLen = buf.getInt();
            if (bitmapLen < 0 || bitmapLen > buf.remaining() - TRAILER_SIZE) {
                throw new CodecException("Invalid checkpoint bitmap length: " + bitmapLen);
            }
            byte[] bitmap = new byte[bitmapLen];
            buf.get(bitmap);
            segments.add(new SegmentSnapshot(baseOffset, lastOffset, liveCount, sealed, bitmap));
        }
        return segments;
    }
}
