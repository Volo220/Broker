package com.volo.broker.persistence.aol.segment;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.DecodedRecord;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.AolFileChannel;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Represents a single immutable-once-sealed AOL data segment file ({@code %020d.log}).
 */
public final class DataSegment implements Closeable {

    private static final int RECORD_LEN_FIELD = Integer.BYTES;
    private static final int MIN_BODY_BYTES = DataRecordCodec.FIXED_BODY_SIZE + Integer.BYTES;

    private final long baseOffset;
    private final Path path;
    private final AolFile file;
    private long lastOffset;
    private boolean sealed;

    private DataSegment(long baseOffset, Path path, AolFile file, boolean sealed) {
        this.baseOffset = baseOffset;
        this.path = path;
        this.file = file;
        this.sealed = sealed;
        this.lastOffset = baseOffset - 1;
    }

    public static String formatFileName(long baseOffset) {
        return "%020d.log".formatted(baseOffset);
    }

    public static DataSegment create(Path dataDir, long baseOffset) throws IOException {
        Path segmentPath = dataDir.resolve(formatFileName(baseOffset));
        AolFileChannel channel = AolFileChannel.createNew(segmentPath);
        try {
            SegmentHeader header = new SegmentHeader(
                    SegmentHeader.CURRENT_VERSION, (short) 0, baseOffset, System.currentTimeMillis());
            channel.write(header.encode());
            channel.force();
            return new DataSegment(baseOffset, segmentPath, channel, false);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    public static DataSegment openExisting(Path path, long expectedBaseOffset, boolean sealed) throws IOException {
        AolFileChannel channel = AolFileChannel.openExisting(path);
        try {
            if (channel.size() < SegmentHeader.SIZE) {
                throw new CodecException("Segment %s is smaller than header size %d".formatted(path, SegmentHeader.SIZE));
            }
            SegmentHeader header = SegmentHeader.decode(channel.read(0, SegmentHeader.SIZE));
            if (header.baseOffset() != expectedBaseOffset) {
                throw new CodecException("Segment %s header baseOffset=%d does not match filename offset=%d"
                        .formatted(path, header.baseOffset(), expectedBaseOffset));
            }
            return new DataSegment(expectedBaseOffset, path, channel, sealed);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    public long append(ByteBuffer[] slices, long queueOffset) throws IOException {
        if (sealed) {
            throw new IllegalStateException("Cannot append to sealed segment: " + path);
        }
        long pos = file.write(slices);
        if (queueOffset > lastOffset) {
            lastOffset = queueOffset;
        }
        return pos;
    }

    public void seal() {
        this.sealed = true;
    }

    public boolean isSealed() {
        return sealed;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long lastOffset() {
        return lastOffset;
    }

    public void updateLastOffset(long offset) {
        if (offset > lastOffset) {
            lastOffset = offset;
        }
    }

    public long size() {
        return file.size();
    }

    public Path path() {
        return path;
    }

    public AolFile file() {
        return file;
    }

    public void scanRecords(DataRecordCodec codec, Consumer<DecodedRecord> visitor) throws IOException {
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(visitor, "visitor");

        long pos = SegmentHeader.SIZE;
        long fileSize = file.size();
        while (pos + RECORD_LEN_FIELD <= fileSize) {
            int recordLength = file.read(pos, RECORD_LEN_FIELD).getInt();
            long recordEnd = pos + RECORD_LEN_FIELD + recordLength;
            if (recordLength < MIN_BODY_BYTES || recordEnd > fileSize) {
                break;
            }
            DecodedRecord decoded = codec.decode(file, pos, recordLength);
            updateLastOffset(decoded.queueOffset());
            visitor.accept(decoded);
            pos = recordEnd;
        }
    }

    @Override
    public void close() throws IOException {
        file.close();
    }
}
