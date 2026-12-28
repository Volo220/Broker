package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.AtomicFileRenamer;
import com.volo.broker.persistence.aol.segment.DataSegment;
import com.volo.broker.persistence.aol.segment.SegmentHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/**
 * Validates existing {@code .idx} files against their {@code .log} segments and
 * rebuilds missing, corrupt, or stale sparse indexes via {@code .idx.tmp} + atomic rename.
 */
public final class SparseIndexBuilder {

    private static final Logger log = LoggerFactory.getLogger(SparseIndexBuilder.class);

    public static final int RECORD_PREFIX_BYTES = Integer.BYTES + Byte.BYTES + Byte.BYTES + Long.BYTES; // 14
    private static final int MIN_BODY_BYTES = DataRecordCodec.FIXED_BODY_SIZE + Integer.BYTES;

    public boolean isConsistent(SparseIndex index, DataSegment segment, int expectedInterval) throws IOException {
        if (index.indexInterval() != expectedInterval) {
            return false;
        }
        long segmentSize = segment.size();
        long count = index.entryCount();
        if (segmentSize <= SegmentHeader.SIZE) {
            return count == 0;
        }
        if (count == 0) {
            return false;
        }

        Optional<SparseIndexEntry> maybeLast = index.lastEntry();
        if (maybeLast.isEmpty()) {
            return false;
        }
        SparseIndexEntry last = maybeLast.get();
        return isLastEntryValid(segment.file(), segmentSize, last, expectedInterval);
    }

    public SparseIndex openOrRebuild(DataSegment segment, Path indexDir, SparseIndexPolicy policy)
            throws IOException {
        Objects.requireNonNull(segment, "segment");
        Objects.requireNonNull(indexDir, "indexDir");
        Objects.requireNonNull(policy, "policy");

        Path idxPath = indexDir.resolve(SparseIndex.formatFileName(segment.baseOffset()));
        if (Files.exists(idxPath)) {
            SparseIndex existing = tryOpenConsistent(idxPath, segment, policy.indexIntervalRecords());
            if (existing != null) {
                return existing;
            }
        }
        return rebuild(segment, indexDir, policy);
    }

    public SparseIndex rebuild(DataSegment segment, Path indexDir, SparseIndexPolicy policy)
            throws IOException {
        Objects.requireNonNull(segment, "segment");
        Objects.requireNonNull(indexDir, "indexDir");
        Objects.requireNonNull(policy, "policy");

        Files.createDirectories(indexDir);
        long baseOffset = segment.baseOffset();
        int interval = policy.indexIntervalRecords();
        Path target = indexDir.resolve(SparseIndex.formatFileName(baseOffset));
        Path tmp = indexDir.resolve(SparseIndex.formatFileName(baseOffset) + ".tmp");
        Files.deleteIfExists(tmp);

        try (SparseIndex tmpIndex = SparseIndex.createAtPath(tmp, baseOffset, interval)) {
            populateIndexFromSegment(segment.file(), tmpIndex, interval);
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(tmp);
            throw e;
        }

        AtomicFileRenamer.rename(tmp, target);
        return SparseIndex.openExisting(target, baseOffset, interval);
    }

    private SparseIndex tryOpenConsistent(Path idxPath, DataSegment segment, int interval) throws IOException {
        SparseIndex candidate = null;
        try {
            candidate = SparseIndex.openExisting(idxPath, segment.baseOffset(), interval);
            if (isConsistent(candidate, segment, interval)) {
                return candidate;
            }
            log.warn("SparseIndex '{}' is inconsistent with segment '{}' — rebuilding", idxPath, segment.path());
            candidate.close();
            return null;
        } catch (CodecException | IllegalArgumentException | IOException e) {
            log.warn("SparseIndex '{}' is corrupt or unreadable ({}) — rebuilding", idxPath, e.getMessage());
            if (candidate != null) {
                try {
                    candidate.close();
                } catch (IOException closeEx) {
                    e.addSuppressed(closeEx);
                }
            }
            return null;
        }
    }

    private static boolean isLastEntryValid(
            AolFile logFile,
            long segmentSize,
            SparseIndexEntry last,
            int expectedInterval
    ) throws IOException {
        long pos = last.physicalPosition();
        if (pos < SegmentHeader.SIZE || pos + RECORD_PREFIX_BYTES > segmentSize) {
            return false;
        }

        ByteBuffer prefix = ByteBuffer.allocate(RECORD_PREFIX_BYTES);
        logFile.read(pos, prefix);
        prefix.flip();
        int recordLength = prefix.getInt();
        prefix.get(); // version
        prefix.get(); // flags
        long logOffset = prefix.getLong();

        if (recordLength < MIN_BODY_BYTES || pos + Integer.BYTES + recordLength > segmentSize) {
            return false;
        }
        if (logOffset != last.queueOffset()) {
            return false;
        }

        long recordsAfter = countRemainingRecords(logFile, pos + Integer.BYTES + recordLength, segmentSize, prefix);
        return recordsAfter < expectedInterval;
    }

    private static long countRemainingRecords(
            AolFile logFile,
            long startPos,
            long segmentSize,
            ByteBuffer prefixScratch
    ) throws IOException {
        long pos = startPos;
        long count = 0;
        while (pos + RECORD_PREFIX_BYTES <= segmentSize) {
            prefixScratch.clear();
            logFile.read(pos, prefixScratch);
            prefixScratch.flip();
            int recordLength = prefixScratch.getInt();
            long recordEnd = pos + Integer.BYTES + recordLength;
            if (recordLength < MIN_BODY_BYTES || recordEnd > segmentSize) {
                break;
            }
            count++;
            pos = recordEnd;
        }
        return count;
    }

    private static void populateIndexFromSegment(AolFile logFile, SparseIndex index, int interval)
            throws IOException {
        long fileSize = logFile.size();
        long pos = SegmentHeader.SIZE;
        long recordIndex = 0;
        ByteBuffer prefix = ByteBuffer.allocate(RECORD_PREFIX_BYTES);

        while (pos + RECORD_PREFIX_BYTES <= fileSize) {
            prefix.clear();
            logFile.read(pos, prefix);
            prefix.flip();
            int recordLength = prefix.getInt();
            prefix.get(); // version
            prefix.get(); // flags
            long queueOffset = prefix.getLong();

            long recordEnd = pos + Integer.BYTES + recordLength;
            if (recordLength < MIN_BODY_BYTES || recordEnd > fileSize) {
                break;
            }
            if (recordIndex % interval == 0) {
                index.append(queueOffset, pos);
            }
            recordIndex++;
            pos = recordEnd;
        }
    }
}
