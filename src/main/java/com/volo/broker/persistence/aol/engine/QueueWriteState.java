package com.volo.broker.persistence.aol.engine;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.checkpoint.CheckpointCapture;
import com.volo.broker.persistence.aol.checkpoint.SegmentSnapshot;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.segment.QueueDataLog;
import com.volo.broker.persistence.aol.state.QueueSegmentStateTracker;
import com.volo.broker.persistence.aol.state.QueueStateJournal;
import com.volo.broker.persistence.aol.state.StateJournalSegment;
import com.volo.broker.persistence.aol.state.StateOpType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

/**
 * Holds per-queue log handles, offset sequence, and bitmap state tracker for the single writer thread.
 */
final class QueueWriteState {

    private static final Logger log = LoggerFactory.getLogger(QueueWriteState.class);

    private final QueueDataLog dataLog;
    private final AolFile dataFile;
    private final QueueStateJournal stateJournal;
    private final QueueSegmentStateTracker stateTracker;
    private final AolFile ackedFile;
    private long nextOffset;

    QueueWriteState(
            QueueDataLog dataLog,
            QueueStateJournal stateJournal,
            QueueSegmentStateTracker stateTracker,
            long nextOffset
    ) {
        this.dataLog = Objects.requireNonNull(dataLog, "dataLog");
        this.dataFile = null;
        this.stateJournal = Objects.requireNonNull(stateJournal, "stateJournal");
        this.stateTracker = Objects.requireNonNull(stateTracker, "stateTracker");
        this.ackedFile = null;
        this.nextOffset = nextOffset;
    }

    QueueWriteState(QueueDataLog dataLog, AolFile ackedFile, long nextOffset) {
        this.dataLog = Objects.requireNonNull(dataLog, "dataLog");
        this.dataFile = null;
        this.stateJournal = null;
        this.stateTracker = null;
        this.ackedFile = Objects.requireNonNull(ackedFile, "ackedFile");
        this.nextOffset = nextOffset;
    }

    QueueWriteState(AolFile dataFile, AolFile ackedFile, long nextOffset) {
        this.dataLog = null;
        this.dataFile = Objects.requireNonNull(dataFile, "dataFile");
        this.stateJournal = null;
        this.stateTracker = null;
        this.ackedFile = Objects.requireNonNull(ackedFile, "ackedFile");
        this.nextOffset = nextOffset;
    }

    void appendData(
            QueuedMessage message,
            CompletableFuture<WriteResult> future,
            DataRecordCodec codec,
            WriteBatchBuffer batch
    ) throws IOException {
        long offset = nextOffset++;
        if (dataLog != null) {
            appendSegmentedData(message, offset, future, batch);
            return;
        }
        ByteBuffer[] slices = codec.encodeSlices(message, offset);
        long physPos = dataFile.write(slices);
        batch.recordDataWrite(dataFile, null, future, offset, physPos);
    }

    private void appendSegmentedData(
            QueuedMessage message,
            long offset,
            CompletableFuture<WriteResult> future,
            WriteBatchBuffer batch
    ) throws IOException {
        QueueDataLog.SegmentWriteResult res = dataLog.append(message, offset);
        if (stateTracker != null) {
            stateTracker.onMessageAppended(res.segmentBaseOffset(), offset);
            for (long sealedBase : res.sealedBaseOffsets()) {
                stateTracker.onSegmentSealed(sealedBase);
            }
        }
        batch.recordDataWrite(res.writtenFile(), res.sealedFile(), future, offset, res.physicalPosition());
    }

    void appendState(
            StateOpType opType,
            long queueOffset,
            CompletableFuture<Void> future,
            WriteBatchBuffer batch
    ) throws IOException {
        if (stateJournal != null) {
            QueueStateJournal.StateWriteResult res =
                    stateJournal.append(opType, queueOffset, System.currentTimeMillis());
            batch.recordStateWrite(res.writtenFile(), res.sealedFile(), future,
                    stateTracker != null ? this : null, queueOffset);
            return;
        }
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES).putLong(queueOffset);
        buf.flip();
        ackedFile.write(buf);
        batch.recordStateWrite(ackedFile, null, future, null, queueOffset);
    }

    OptionalLong markRemoved(long queueOffset) {
        return stateTracker == null ? OptionalLong.empty() : stateTracker.markRemoved(queueOffset);
    }

    void reclaimEmptySegments() {
        if (dataLog == null || stateTracker == null) {
            return;
        }
        long protectedLast = dataLog.lastSegmentBaseOffset();
        for (long baseOffset : stateTracker.findReclaimableSegments(protectedLast)) {
            try {
                if (dataLog.deleteSegment(baseOffset)) {
                    stateTracker.removeSegment(baseOffset);
                }
            } catch (IOException e) {
                log.warn("Failed to reclaim empty data segment baseOffset={}: {}", baseOffset, e.getMessage());
            }
        }
    }

    long nextOffset() {
        return nextOffset;
    }

    CheckpointCapture captureCheckpoint() {
        long lastStateSeq = stateJournal != null ? stateJournal.lastWrittenStateSeq() : -1L;
        long stateBytes = stateJournal != null ? stateJournal.totalSizeBytes() : 0L;
        List<SegmentSnapshot> snapshots = stateTracker != null ? stateTracker.snapshotAll() : List.of();
        return new CheckpointCapture(lastStateSeq, nextOffset, stateBytes, snapshots);
    }

    List<StateJournalSegment> detachObsoleteStateSegments(long maxAppliedStateSeq) {
        if (stateJournal == null) {
            return List.of();
        }
        return stateJournal.detachSegmentsUpTo(maxAppliedStateSeq);
    }
}
