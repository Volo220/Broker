package com.volo.broker.persistence.aol.segment;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.DecodedRecord;
import com.volo.broker.persistence.aol.index.SparseIndex;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Manages the ordered collection of {@link DataSegment} files for a single queue.
 */
public final class QueueDataLog implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(QueueDataLog.class);

    public record SegmentWriteResult(
            long queueOffset,
            long physicalPosition,
            long segmentBaseOffset,
            List<Long> sealedBaseOffsets,
            AolFile writtenFile,
            @Nullable AolFile sealedFile
    ) {}

    private record RolloverOutcome(@Nullable AolFile sealedFile, List<Long> sealedBaseOffsets) {}

    private final Path dataDir;
    private final @Nullable Path indexDir;
    private final SegmentRolloverPolicy policy;
    private final SparseIndexPolicy indexPolicy;
    private final DataRecordCodec codec;
    private final NavigableMap<Long, DataSegment> segments;
    private @Nullable DataSegment activeSegment;
    private long nextOffset;

    private QueueDataLog(
            Path dataDir,
            @Nullable Path indexDir,
            SegmentRolloverPolicy policy,
            SparseIndexPolicy indexPolicy,
            DataRecordCodec codec,
            DataSegmentLoader.LoadedSegments loaded
    ) {
        this.dataDir = dataDir;
        this.indexDir = indexDir;
        this.policy = policy;
        this.indexPolicy = indexPolicy;
        this.codec = codec;
        this.segments = loaded.segments();
        this.activeSegment = loaded.activeSegment();
        this.nextOffset = loaded.nextOffset();
    }

    public static QueueDataLog open(
            Path dataDir,
            SegmentRolloverPolicy policy,
            DataRecordCodec codec,
            SegmentTailValidator tailValidator
    ) throws IOException {
        return open(dataDir, null, policy, SparseIndexPolicy.DEFAULT, codec, tailValidator);
    }

    public static QueueDataLog open(
            Path dataDir,
            @Nullable Path indexDir,
            SegmentRolloverPolicy policy,
            SparseIndexPolicy indexPolicy,
            DataRecordCodec codec,
            SegmentTailValidator tailValidator
    ) throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(indexPolicy, "indexPolicy");
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(tailValidator, "tailValidator");

        DataSegmentLoader.LoadedSegments loaded =
                new DataSegmentLoader().load(dataDir, indexDir, indexPolicy, codec, tailValidator);
        return new QueueDataLog(dataDir, indexDir, policy, indexPolicy, codec, loaded);
    }

    public SegmentWriteResult append(QueuedMessage message, long queueOffset) throws IOException {
        Objects.requireNonNull(message, "message");
        int encodedSize = codec.computeEncodedSize(message);
        if (encodedSize > policy.maxMessageBytes()) {
            throw new CodecException("Encoded message size %d exceeds maxMessageBytes %d"
                    .formatted(encodedSize, policy.maxMessageBytes()));
        }

        RolloverOutcome preRoll = prepareSegmentForAppend(queueOffset, encodedSize);
        DataSegment target = activeSegment;
        long targetBaseOffset = target.baseOffset();
        ByteBuffer[] slices = codec.encodeSlices(message, queueOffset);
        long physicalPos = target.append(slices, queueOffset);
        if (queueOffset >= nextOffset) {
            nextOffset = queueOffset + 1;
        }

        RolloverOutcome finalRoll = sealIfOversized(target, targetBaseOffset, preRoll);
        return new SegmentWriteResult(
                queueOffset, physicalPos, targetBaseOffset,
                finalRoll.sealedBaseOffsets(), target.file(), finalRoll.sealedFile());
    }

    public Collection<DataSegment> segments() { return Collections.unmodifiableCollection(segments.values()); }
    public long lastSegmentBaseOffset() { return segments.isEmpty() ? -1L : segments.lastKey(); }
    public long nextOffset() { return nextOffset; }
    public int segmentCount() { return segments.size(); }
    public boolean isEmpty() { return segments.isEmpty(); }

    public Optional<DecodedRecord> readByOffset(long targetOffset) throws IOException {
        var entry = segments.floorEntry(targetOffset);
        return entry == null ? Optional.empty() : entry.getValue().readByOffset(targetOffset, codec);
    }

    public boolean deleteSegment(long baseOffset) throws IOException {
        DataSegment segment = segments.get(baseOffset);
        if (segment == null || !segment.isSealed() || baseOffset == segments.lastKey()) {
            return false;
        }
        segments.remove(baseOffset);
        Path indexPath = segment.indexPath();
        segment.close();
        boolean deleted = Files.deleteIfExists(segment.path());
        if (indexPath != null) {
            Files.deleteIfExists(indexPath);
        }
        log.info("Reclaimed empty sealed data segment '{}' (deleted={})", segment.path(), deleted);
        return deleted;
    }

    public void scanAll(Consumer<DecodedRecord> visitor) throws IOException {
        long maxOffset = -1L;
        for (DataSegment segment : segments.values()) {
            segment.scanRecords(codec, visitor);
            maxOffset = Math.max(maxOffset, segment.lastOffset());
        }
        if (maxOffset >= 0 && maxOffset + 1 > nextOffset) {
            nextOffset = maxOffset + 1;
        }
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (DataSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        segments.clear();
        activeSegment = null;
        if (first != null) {
            throw first;
        }
    }

    private RolloverOutcome prepareSegmentForAppend(long queueOffset, int encodedSize) throws IOException {
        if (activeSegment == null) {
            openNewActiveSegment(queueOffset);
            return new RolloverOutcome(null, List.of());
        }
        if (!shouldRollBeforeWrite(activeSegment, encodedSize)) {
            return new RolloverOutcome(null, List.of());
        }
        List<Long> sealedOffsets = new ArrayList<>(2);
        sealedOffsets.add(activeSegment.baseOffset());
        AolFile sealedFile = sealActiveSegment();
        openNewActiveSegment(queueOffset);
        return new RolloverOutcome(sealedFile, sealedOffsets);
    }

    private RolloverOutcome sealIfOversized(DataSegment target, long targetBaseOffset, RolloverOutcome preRoll) {
        if (target.size() - SegmentHeader.SIZE <= policy.targetSegmentBytes()) {
            return preRoll;
        }
        List<Long> sealedOffsets = preRoll.sealedBaseOffsets().isEmpty()
                ? List.of(targetBaseOffset)
                : appendOffset(preRoll.sealedBaseOffsets(), targetBaseOffset);
        return new RolloverOutcome(sealActiveSegment(), sealedOffsets);
    }

    private static List<Long> appendOffset(List<Long> offsets, long value) {
        offsets.add(value);
        return offsets;
    }

    private boolean shouldRollBeforeWrite(DataSegment current, int encodedSize) {
        return current.size() > SegmentHeader.SIZE
                && current.size() + encodedSize > policy.targetSegmentBytes();
    }

    private AolFile sealActiveSegment() {
        DataSegment old = activeSegment;
        old.seal();
        activeSegment = null;
        return old.file();
    }

    private void openNewActiveSegment(long baseOffset) throws IOException {
        DataSegment created = DataSegment.create(dataDir, baseOffset);
        if (indexDir != null) {
            try {
                SparseIndex index = SparseIndex.create(indexDir, baseOffset, indexPolicy.indexIntervalRecords());
                created.attachIndex(index, 0L);
            } catch (IOException | RuntimeException e) {
                log.warn("Failed to create sparse index for segment '{}' (continuing without index): {}",
                        created.path(), e.getMessage());
            }
        }
        segments.put(baseOffset, created);
        activeSegment = created;
    }
}
