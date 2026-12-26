package com.volo.broker.persistence.aol.segment;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.DecodedRecord;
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
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Stream;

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

    private final Path dataDir;
    private final SegmentRolloverPolicy policy;
    private final DataRecordCodec codec;
    private final NavigableMap<Long, DataSegment> segments = new TreeMap<>();
    private @Nullable DataSegment activeSegment;
    private long nextOffset;

    private QueueDataLog(Path dataDir, SegmentRolloverPolicy policy, DataRecordCodec codec) {
        this.dataDir = dataDir;
        this.policy = policy;
        this.codec = codec;
    }

    public static QueueDataLog open(
            Path dataDir,
            SegmentRolloverPolicy policy,
            DataRecordCodec codec,
            SegmentTailValidator tailValidator
    ) throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(tailValidator, "tailValidator");
        Files.createDirectories(dataDir);

        QueueDataLog dataLog = new QueueDataLog(dataDir, policy, codec);
        List<Long> offsets = listSegmentOffsets(dataDir);
        if (offsets.isEmpty()) {
            return dataLog;
        }

        try {
            dataLog.openSegments(offsets, tailValidator);
            return dataLog;
        } catch (IOException | RuntimeException e) {
            dataLog.close();
            throw e;
        }
    }

    public SegmentWriteResult append(QueuedMessage message, long queueOffset) throws IOException {
        Objects.requireNonNull(message, "message");
        int encodedSize = codec.computeEncodedSize(message);
        if (encodedSize > policy.maxMessageBytes()) {
            throw new CodecException("Encoded message size %d exceeds maxMessageBytes %d"
                    .formatted(encodedSize, policy.maxMessageBytes()));
        }

        AolFile sealedFile = null;
        List<Long> sealedBaseOffsets = List.of();
        if (activeSegment == null) {
            openNewActiveSegment(queueOffset);
        } else if (shouldRollBeforeWrite(activeSegment, encodedSize)) {
            sealedBaseOffsets = new ArrayList<>(2);
            sealedBaseOffsets.add(activeSegment.baseOffset());
            sealedFile = sealActiveSegment();
            openNewActiveSegment(queueOffset);
        }

        DataSegment target = activeSegment;
        long targetBaseOffset = target.baseOffset();
        ByteBuffer[] slices = codec.encodeSlices(message, queueOffset);
        long physicalPos = target.append(slices, queueOffset);
        if (queueOffset >= nextOffset) {
            nextOffset = queueOffset + 1;
        }

        // Oversized message gets its own isolated segment, immediately sealed.
        if (target.size() - SegmentHeader.SIZE > policy.targetSegmentBytes()) {
            if (sealedBaseOffsets.isEmpty()) {
                sealedBaseOffsets = List.of(targetBaseOffset);
            } else {
                sealedBaseOffsets.add(targetBaseOffset);
            }
            sealedFile = sealActiveSegment();
        }
        return new SegmentWriteResult(queueOffset, physicalPos, targetBaseOffset, sealedBaseOffsets, target.file(), sealedFile);
    }

    public Collection<DataSegment> segments() {
        return Collections.unmodifiableCollection(segments.values());
    }

    public long lastSegmentBaseOffset() {
        return segments.isEmpty() ? -1L : segments.lastKey();
    }

    public boolean deleteSegment(long baseOffset) throws IOException {
        DataSegment segment = segments.get(baseOffset);
        if (segment == null || !segment.isSealed() || baseOffset == segments.lastKey()) {
            return false;
        }
        segments.remove(baseOffset);
        segment.close();
        boolean deleted = Files.deleteIfExists(segment.path());
        log.info("Reclaimed empty sealed data segment '{}' (deleted={})", segment.path(), deleted);
        return deleted;
    }

    public void scanAll(Consumer<DecodedRecord> visitor) throws IOException {
        long maxOffset = -1L;
        for (DataSegment segment : segments.values()) {
            segment.scanRecords(codec, record -> {
                visitor.accept(record);
            });
            maxOffset = Math.max(maxOffset, segment.lastOffset());
        }
        if (maxOffset >= 0 && maxOffset + 1 > nextOffset) {
            nextOffset = maxOffset + 1;
        }
    }

    public long nextOffset() {
        return nextOffset;
    }

    public int segmentCount() {
        return segments.size();
    }

    public boolean isEmpty() {
        return segments.isEmpty();
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (DataSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                if (first == null) first = e;
            }
        }
        segments.clear();
        activeSegment = null;
        if (first != null) throw first;
    }

    private void openSegments(List<Long> offsets, SegmentTailValidator tailValidator) throws IOException {
        for (int i = 0; i < offsets.size(); i++) {
            long baseOffset = offsets.get(i);
            boolean isLast = (i == offsets.size() - 1);
            Path path = dataDir.resolve(DataSegment.formatFileName(baseOffset));
            DataSegment segment = DataSegment.openExisting(path, baseOffset, !isLast);
            segments.put(baseOffset, segment);
            if (isLast) {
                validateActiveTail(segment, tailValidator);
                activeSegment = segment;
                nextOffset = computeNextOffsetFromLast(segment);
            }
        }
    }

    private void validateActiveTail(DataSegment segment, SegmentTailValidator tailValidator) throws IOException {
        SegmentTailValidator.ValidationResult tail = tailValidator.validate(segment.file(), SegmentHeader.SIZE);
        if (tail.truncationNeeded()) {
            log.warn("Segment '{}': truncating corrupt tail at {} (was {})",
                    segment.path(), tail.lastValidPosition(), segment.size());
            segment.file().truncate(tail.lastValidPosition());
        }
    }

    private long computeNextOffsetFromLast(DataSegment segment) throws IOException {
        long[] max = {segment.baseOffset() - 1};
        segment.scanRecords(codec, rec -> {
            rec.message().getPayload().release();
            if (rec.queueOffset() > max[0]) {
                max[0] = rec.queueOffset();
            }
        });
        return max[0] < segment.baseOffset() ? segment.baseOffset() : max[0] + 1;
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
        segments.put(baseOffset, created);
        activeSegment = created;
    }

    private static List<Long> listSegmentOffsets(Path dataDir) throws IOException {
        try (Stream<Path> stream = Files.list(dataDir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(".log") && isNumericStem(name))
                    .map(name -> Long.parseLong(name.substring(0, name.length() - 4)))
                    .sorted()
                    .toList();
        }
    }

    private static boolean isNumericStem(String fileName) {
        String stem = fileName.substring(0, fileName.length() - 4);
        if (stem.isEmpty()) return false;
        for (int i = 0; i < stem.length(); i++) {
            if (!Character.isDigit(stem.charAt(i))) return false;
        }
        return true;
    }
}
