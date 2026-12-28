package com.volo.broker.persistence.aol.segment;

import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.index.SparseIndex;
import com.volo.broker.persistence.aol.index.SparseIndexBuilder;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Discovers, opens, tail-validates, indexes, and cleans orphan index files for a queue's data segments.
 */
final class DataSegmentLoader {

    private static final Logger log = LoggerFactory.getLogger(DataSegmentLoader.class);
    private static final String LOG_SUFFIX = ".log";

    record LoadedSegments(
            NavigableMap<Long, DataSegment> segments,
            @Nullable DataSegment activeSegment,
            long nextOffset
    ) {}

    private final SparseIndexBuilder indexBuilder = new SparseIndexBuilder();

    LoadedSegments load(
            Path dataDir,
            @Nullable Path indexDir,
            SparseIndexPolicy indexPolicy,
            DataRecordCodec codec,
            SegmentTailValidator tailValidator
    ) throws IOException {
        Files.createDirectories(dataDir);
        if (indexDir != null) {
            Files.createDirectories(indexDir);
        }

        List<Long> offsets = listSegmentOffsets(dataDir);
        if (offsets.isEmpty()) {
            cleanupOrphanIndexes(indexDir, offsets);
            return new LoadedSegments(new TreeMap<>(), null, 0L);
        }

        NavigableMap<Long, DataSegment> segments = new TreeMap<>();
        try {
            LoadedSegments loaded = openSegments(offsets, dataDir, indexDir, indexPolicy, codec, tailValidator, segments);
            cleanupOrphanIndexes(indexDir, offsets);
            return loaded;
        } catch (IOException | RuntimeException e) {
            closeAllQuietly(segments, e);
            throw e;
        }
    }

    private LoadedSegments openSegments(
            List<Long> offsets,
            Path dataDir,
            @Nullable Path indexDir,
            SparseIndexPolicy indexPolicy,
            DataRecordCodec codec,
            SegmentTailValidator tailValidator,
            NavigableMap<Long, DataSegment> segments
    ) throws IOException {
        DataSegment activeSegment = null;
        long nextOffset = 0L;

        for (int i = 0; i < offsets.size(); i++) {
            long baseOffset = offsets.get(i);
            boolean isLast = (i == offsets.size() - 1);
            Path path = dataDir.resolve(DataSegment.formatFileName(baseOffset));
            DataSegment segment = DataSegment.openExisting(path, baseOffset, !isLast);
            segments.put(baseOffset, segment);

            long recordCount = 0L;
            if (isLast) {
                validateActiveTail(segment, tailValidator);
                activeSegment = segment;
                long[] countHolder = {0L};
                nextOffset = computeNextOffsetFromLast(segment, codec, countHolder);
                recordCount = countHolder[0];
            }
            if (indexDir != null) {
                SparseIndex index = indexBuilder.openOrRebuild(segment, indexDir, indexPolicy);
                segment.attachIndex(index, recordCount);
            }
        }
        return new LoadedSegments(segments, activeSegment, nextOffset);
    }

    private static void validateActiveTail(DataSegment segment, SegmentTailValidator tailValidator)
            throws IOException {
        SegmentTailValidator.ValidationResult tail = tailValidator.validate(segment.file(), SegmentHeader.SIZE);
        if (tail.truncationNeeded()) {
            log.warn("Segment '{}': truncating corrupt tail at {} (was {})",
                    segment.path(), tail.lastValidPosition(), segment.size());
            segment.file().truncate(tail.lastValidPosition());
        }
    }

    private static long computeNextOffsetFromLast(
            DataSegment segment,
            DataRecordCodec codec,
            long[] recordCountOut
    ) throws IOException {
        long[] max = {segment.baseOffset() - 1};
        segment.scanRecords(codec, rec -> {
            rec.message().getPayload().release();
            recordCountOut[0]++;
            if (rec.queueOffset() > max[0]) {
                max[0] = rec.queueOffset();
            }
        });
        return max[0] < segment.baseOffset() ? segment.baseOffset() : max[0] + 1;
    }

    private static void cleanupOrphanIndexes(@Nullable Path indexDir, List<Long> segmentOffsets) throws IOException {
        if (indexDir == null || !Files.isDirectory(indexDir)) {
            return;
        }
        Set<String> expectedNames = new HashSet<>(segmentOffsets.size());
        for (Long offset : segmentOffsets) {
            expectedNames.add(SparseIndex.formatFileName(offset));
        }
        try (Stream<Path> stream = Files.list(indexDir)) {
            for (Path candidate : stream.toList()) {
                String name = candidate.getFileName().toString();
                if (name.endsWith(".idx.tmp") || (name.endsWith(".idx") && !expectedNames.contains(name))) {
                    Files.deleteIfExists(candidate);
                }
            }
        }
    }

    private static List<Long> listSegmentOffsets(Path dataDir) throws IOException {
        try (Stream<Path> stream = Files.list(dataDir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(LOG_SUFFIX) && isNumericStem(name))
                    .map(name -> Long.parseLong(name.substring(0, name.length() - LOG_SUFFIX.length())))
                    .sorted()
                    .toList();
        }
    }

    private static boolean isNumericStem(String fileName) {
        String stem = fileName.substring(0, fileName.length() - LOG_SUFFIX.length());
        if (stem.isEmpty()) {
            return false;
        }
        for (int i = 0; i < stem.length(); i++) {
            if (!Character.isDigit(stem.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static void closeAllQuietly(NavigableMap<Long, DataSegment> segments, Throwable primary) {
        for (DataSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException suppressed) {
                primary.addSuppressed(suppressed);
            }
        }
        segments.clear();
    }
}
