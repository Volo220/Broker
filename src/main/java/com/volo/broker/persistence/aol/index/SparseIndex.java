package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.AolFileFactory;
import com.volo.broker.persistence.aol.segment.SegmentHeader;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Disk-backed sparse index ({@code %020d.idx}) for a single data segment.
 * Performs binary search directly over {@link AolFile} without holding index arrays in heap.
 * Never participates in {@code fsync()} — the {@code .log} file remains the source of truth.
 */
public final class SparseIndex implements Closeable {

    private static final String FILE_FORMAT = "%020d.idx";

    private final long baseOffset;
    private final int indexInterval;
    private final Path path;
    private final AolFile file;

    private SparseIndex(long baseOffset, int indexInterval, Path path, AolFile file) {
        this.baseOffset = baseOffset;
        this.indexInterval = indexInterval;
        this.path = path;
        this.file = file;
    }

    public static String formatFileName(long baseOffset) {
        return FILE_FORMAT.formatted(baseOffset);
    }

    public static SparseIndex create(Path indexDir, long baseOffset, int indexInterval) throws IOException {
        return create(indexDir, baseOffset, indexInterval, AolFileFactory.SYSTEM);
    }

    public static SparseIndex create(
            Path indexDir, long baseOffset, int indexInterval, AolFileFactory fileFactory
    ) throws IOException {
        Objects.requireNonNull(indexDir, "indexDir");
        Objects.requireNonNull(fileFactory, "fileFactory");
        fileFactory.ensureDirectory(indexDir);
        Path indexPath = indexDir.resolve(formatFileName(baseOffset));
        fileFactory.deleteIfExists(indexPath);
        return createAtPath(indexPath, baseOffset, indexInterval, fileFactory);
    }

    static SparseIndex createAtPath(Path indexPath, long baseOffset, int indexInterval) throws IOException {
        return createAtPath(indexPath, baseOffset, indexInterval, AolFileFactory.SYSTEM);
    }

    static SparseIndex createAtPath(
            Path indexPath, long baseOffset, int indexInterval, AolFileFactory fileFactory
    ) throws IOException {
        Objects.requireNonNull(fileFactory, "fileFactory");
        AolFile channel = fileFactory.createNew(indexPath);
        try {
            SparseIndexHeader header = new SparseIndexHeader(
                    SparseIndexHeader.CURRENT_VERSION, (short) 0, baseOffset, indexInterval);
            channel.write(header.encode());
            return new SparseIndex(baseOffset, indexInterval, indexPath, channel);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    public static SparseIndex openExisting(Path path, long expectedBaseOffset, int expectedInterval)
            throws IOException {
        return openExisting(path, expectedBaseOffset, expectedInterval, AolFileFactory.SYSTEM);
    }

    public static SparseIndex openExisting(
            Path path, long expectedBaseOffset, int expectedInterval, AolFileFactory fileFactory
    ) throws IOException {
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(fileFactory, "fileFactory");
        AolFile channel = fileFactory.openExisting(path);
        try {
            long size = channel.size();
            if (size < SparseIndexHeader.SIZE) {
                throw new CodecException(
                        "SparseIndex %s is smaller than header size %d".formatted(path, SparseIndexHeader.SIZE));
            }
            SparseIndexHeader header = SparseIndexHeader.decode(channel.read(0, SparseIndexHeader.SIZE));
            validateHeader(path, header, expectedBaseOffset, expectedInterval, size);
            return new SparseIndex(expectedBaseOffset, header.indexInterval(), path, channel);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    private static void validateHeader(
            Path path,
            SparseIndexHeader header,
            long expectedBaseOffset,
            int expectedInterval,
            long fileSize
    ) {
        if (header.baseOffset() != expectedBaseOffset) {
            throw new CodecException("SparseIndex %s baseOffset=%d does not match expected %d"
                    .formatted(path, header.baseOffset(), expectedBaseOffset));
        }
        if (header.indexInterval() != expectedInterval) {
            throw new CodecException("SparseIndex %s indexInterval=%d does not match expected %d"
                    .formatted(path, header.indexInterval(), expectedInterval));
        }
        long payloadBytes = fileSize - SparseIndexHeader.SIZE;
        if (payloadBytes % SparseIndexEntry.SIZE != 0) {
            throw new CodecException("SparseIndex %s has partial entry bytes (%d)"
                    .formatted(path, payloadBytes));
        }
    }

    public void append(long queueOffset, long physicalPosition) throws IOException {
        SparseIndexEntry entry = new SparseIndexEntry(queueOffset, physicalPosition);
        file.write(entry.encode());
    }

    public OptionalLong lookupFloorPosition(long targetOffset) throws IOException {
        if (targetOffset < baseOffset) {
            return OptionalLong.empty();
        }
        long count = entryCount();
        if (count == 0) {
            return OptionalLong.of(SegmentHeader.SIZE);
        }

        long lo = 0;
        long hi = count - 1;
        long floorPos = SegmentHeader.SIZE;
        ByteBuffer buf = ByteBuffer.allocate(SparseIndexEntry.SIZE);

        while (lo <= hi) {
            long mid = (lo + hi) >>> 1;
            SparseIndexEntry entry = readEntry(mid, buf);
            if (entry.queueOffset() <= targetOffset) {
                floorPos = entry.physicalPosition();
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return OptionalLong.of(floorPos);
    }

    public long entryCount() {
        long payloadBytes = file.size() - SparseIndexHeader.SIZE;
        return payloadBytes <= 0 ? 0L : payloadBytes / SparseIndexEntry.SIZE;
    }

    public Optional<SparseIndexEntry> lastEntry() throws IOException {
        long count = entryCount();
        if (count == 0) {
            return Optional.empty();
        }
        return Optional.of(readEntry(count - 1, ByteBuffer.allocate(SparseIndexEntry.SIZE)));
    }

    public long baseOffset() {
        return baseOffset;
    }

    public int indexInterval() {
        return indexInterval;
    }

    public Path path() {
        return path;
    }

    @Override
    public void close() throws IOException {
        file.close();
    }

    private SparseIndexEntry readEntry(long index, ByteBuffer scratch) throws IOException {
        scratch.clear();
        long pos = SparseIndexHeader.SIZE + index * SparseIndexEntry.SIZE;
        file.read(pos, scratch);
        scratch.flip();
        return SparseIndexEntry.decode(scratch);
    }
}
