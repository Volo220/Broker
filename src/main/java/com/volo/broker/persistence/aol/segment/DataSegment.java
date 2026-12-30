package com.volo.broker.persistence.aol.segment;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.DecodedRecord;
import com.volo.broker.persistence.aol.index.SparseIndex;
import com.volo.broker.persistence.aol.index.SparseIndexBuilder;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.AolFileFactory;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.LongPredicate;

/**
 * Represents a single immutable-once-sealed AOL data segment file ({@code %020d.log}).
 */
public final class DataSegment implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(DataSegment.class);
    private static final int RECORD_LEN_FIELD = Integer.BYTES;
    private static final int MIN_BODY_BYTES = DataRecordCodec.FIXED_BODY_SIZE + Integer.BYTES;

    private final long baseOffset;
    private final Path path;
    private final AolFile file;
    private long lastOffset;
    private boolean sealed;
    private @Nullable SparseIndex sparseIndex;
    private int indexInterval;
    private long recordCount;
    private boolean indexWritable;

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
        return create(dataDir, baseOffset, AolFileFactory.SYSTEM);
    }

    public static DataSegment create(Path dataDir, long baseOffset, AolFileFactory fileFactory) throws IOException {
        Objects.requireNonNull(fileFactory, "fileFactory");
        Path segmentPath = dataDir.resolve(formatFileName(baseOffset));
        AolFile channel = fileFactory.createNew(segmentPath);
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
        return openExisting(path, expectedBaseOffset, sealed, AolFileFactory.SYSTEM);
    }

    public static DataSegment openExisting(
            Path path, long expectedBaseOffset, boolean sealed, AolFileFactory fileFactory
    ) throws IOException {
        Objects.requireNonNull(fileFactory, "fileFactory");
        AolFile channel = fileFactory.openExisting(path);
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

    public void attachIndex(SparseIndex index, long initialRecordCount) {
        this.sparseIndex = Objects.requireNonNull(index, "index");
        this.indexInterval = index.indexInterval();
        this.recordCount = Math.max(0L, initialRecordCount);
        this.indexWritable = true;
    }

    public @Nullable SparseIndex sparseIndex() {
        return sparseIndex;
    }

    public @Nullable Path indexPath() {
        return sparseIndex != null ? sparseIndex.path() : null;
    }

    public long append(ByteBuffer[] slices, long queueOffset) throws IOException {
        if (sealed) {
            throw new IllegalStateException("Cannot append to sealed segment: " + path);
        }
        long pos = file.write(slices);
        if (queueOffset > lastOffset) {
            lastOffset = queueOffset;
        }
        appendIndexEntryIfDue(queueOffset, pos);
        recordCount++;
        return pos;
    }

    private void appendIndexEntryIfDue(long queueOffset, long pos) {
        if (sparseIndex == null || !indexWritable || recordCount % indexInterval != 0) {
            return;
        }
        try {
            sparseIndex.append(queueOffset, pos);
        } catch (IOException e) {
            indexWritable = false;
            log.warn("Failed to append sparse index entry for segment '{}' at offset={} (disabling index writes): {}",
                    path, queueOffset, e.getMessage());
        }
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

    public Optional<DecodedRecord> readByOffset(long targetOffset, DataRecordCodec codec) throws IOException {
        Objects.requireNonNull(codec, "codec");
        if (targetOffset < baseOffset || (lastOffset >= baseOffset && targetOffset > lastOffset)) {
            return Optional.empty();
        }
        long pos = sparseIndex != null
                ? sparseIndex.lookupFloorPosition(targetOffset).orElse(SegmentHeader.SIZE)
                : SegmentHeader.SIZE;
        long fileSize = file.size();
        ByteBuffer prefix = ByteBuffer.allocate(SparseIndexBuilder.RECORD_PREFIX_BYTES);

        while (pos + SparseIndexBuilder.RECORD_PREFIX_BYTES <= fileSize) {
            prefix.clear();
            file.read(pos, prefix);
            prefix.flip();
            int recordLength = prefix.getInt();
            prefix.get(); // version
            prefix.get(); // flags
            long currentOffset = prefix.getLong();

            long recordEnd = pos + RECORD_LEN_FIELD + recordLength;
            if (recordLength < MIN_BODY_BYTES || recordEnd > fileSize) {
                return Optional.empty();
            }
            if (currentOffset == targetOffset) {
                return Optional.of(codec.decode(file, pos, recordLength));
            }
            if (currentOffset > targetOffset) {
                return Optional.empty();
            }
            pos = recordEnd;
        }
        return Optional.empty();
    }

    public void scanRecords(DataRecordCodec codec, Consumer<DecodedRecord> visitor) throws IOException {
        scanLiveRecords(codec, offset -> false, visitor);
    }

    public void scanLiveRecords(
            DataRecordCodec codec,
            LongPredicate isRemoved,
            Consumer<DecodedRecord> visitor
    ) throws IOException {
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(isRemoved, "isRemoved");
        Objects.requireNonNull(visitor, "visitor");

        long pos = SegmentHeader.SIZE;
        long fileSize = file.size();
        ByteBuffer prefix = ByteBuffer.allocate(SparseIndexBuilder.RECORD_PREFIX_BYTES);

        while (pos + SparseIndexBuilder.RECORD_PREFIX_BYTES <= fileSize) {
            prefix.clear();
            file.read(pos, prefix);
            prefix.flip();
            int recordLength = prefix.getInt();
            prefix.get(); // version
            prefix.get(); // flags
            long queueOffset = prefix.getLong();

            long recordEnd = pos + RECORD_LEN_FIELD + recordLength;
            if (recordLength < MIN_BODY_BYTES || recordEnd > fileSize) {
                break;
            }
            updateLastOffset(queueOffset);
            if (!isRemoved.test(queueOffset)) {
                visitor.accept(codec.decode(file, pos, recordLength));
            }
            pos = recordEnd;
        }
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        try {
            file.close();
        } catch (IOException e) {
            first = e;
        }
        if (sparseIndex != null) {
            try {
                sparseIndex.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                } else {
                    first.addSuppressed(e);
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
