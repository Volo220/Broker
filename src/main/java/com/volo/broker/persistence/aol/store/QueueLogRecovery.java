package com.volo.broker.persistence.aol.store;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.RecoveryResult;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.aol.segment.DataSegment;
import com.volo.broker.persistence.aol.segment.QueueDataLog;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;
import com.volo.broker.persistence.aol.state.QueueSegmentStateTracker;
import com.volo.broker.persistence.aol.state.QueueStateJournal;
import com.volo.broker.persistence.aol.state.StateJournalRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateRecordCodec;
import com.volo.broker.persistence.aol.state.StateTailValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Coordinates single-queue recovery: replays the state journal into bitmap state,
 * scans live data records, and reclaims empty sealed data segments.
 */
final class QueueLogRecovery {

    private static final Logger log = LoggerFactory.getLogger(QueueLogRecovery.class);

    record RecoveredQueue(
            RecoveryResult result,
            QueueLogHandle handle,
            QueueSegmentStateTracker tracker,
            long stateSeq
    ) {}

    private final QueueStorageRegistry registry;
    private final SegmentRolloverPolicy dataPolicy;
    private final SparseIndexPolicy indexPolicy;
    private final StateJournalRolloverPolicy statePolicy;
    private final DataRecordCodec dataCodec;
    private final SegmentTailValidator dataTailValidator;
    private final StateRecordCodec stateCodec;
    private final StateTailValidator stateTailValidator;

    QueueLogRecovery(
            QueueStorageRegistry registry,
            SegmentRolloverPolicy dataPolicy,
            SparseIndexPolicy indexPolicy,
            StateJournalRolloverPolicy statePolicy,
            DataRecordCodec dataCodec,
            SegmentTailValidator dataTailValidator,
            StateRecordCodec stateCodec,
            StateTailValidator stateTailValidator
    ) {
        this.registry = registry;
        this.dataPolicy = dataPolicy;
        this.indexPolicy = indexPolicy;
        this.statePolicy = statePolicy;
        this.dataCodec = dataCodec;
        this.dataTailValidator = dataTailValidator;
        this.stateCodec = stateCodec;
        this.stateTailValidator = stateTailValidator;
    }

    Optional<RecoveredQueue> recover(long queueId, String queuePath) throws IOException {
        Path dataDir = registry.dataDir(queueId);
        if (!Files.isDirectory(dataDir)) {
            log.info("No data directory for queue '{}' (id={}) — starting fresh.", queuePath, queueId);
            return Optional.empty();
        }

        registry.ensureQueueDirectories(queueId);
        QueueDataLog dataLog = QueueDataLog.open(
                dataDir, registry.indexDir(queueId), dataPolicy, indexPolicy, dataCodec, dataTailValidator);
        if (dataLog.isEmpty()) {
            dataLog.close();
            log.info("No data segments for queue '{}' (id={}) — starting fresh.", queuePath, queueId);
            return Optional.empty();
        }

        return Optional.of(recoverNonEmpty(queueId, dataLog));
    }

    private RecoveredQueue recoverNonEmpty(long queueId, QueueDataLog dataLog) throws IOException {
        QueueStateJournal stateJournal = null;
        try {
            Path stateDir = registry.stateDir(queueId);
            stateJournal = QueueStateJournal.open(stateDir, statePolicy, stateCodec, stateTailValidator);
            QueueSegmentStateTracker tracker = replayStateIntoTracker(dataLog, stateJournal);
            List<QueuedMessage> live = new ArrayList<>();
            long maxOffset = scanLiveMessages(dataLog, tracker, live);
            reclaimEmptySegments(dataLog, tracker);

            long nextOffset = maxOffset < 0 ? 0L : maxOffset + 1L;
            return new RecoveredQueue(
                    new RecoveryResult(live, nextOffset),
                    new QueueLogHandle(dataLog, stateJournal),
                    tracker,
                    stateJournal.nextStateSeq()
            );
        } catch (IOException | RuntimeException e) {
            QueueLogHandle.closeQuietly(stateJournal, e);
            QueueLogHandle.closeQuietly(dataLog, e);
            throw e;
        }
    }

    private static QueueSegmentStateTracker replayStateIntoTracker(
            QueueDataLog dataLog,
            QueueStateJournal stateJournal
    ) throws IOException {
        QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
        for (DataSegment segment : dataLog.segments()) {
            tracker.registerSegment(segment.baseOffset(), segment.isSealed());
        }
        stateJournal.replayAll(rec -> tracker.markRemovedDuringReplay(rec.queueOffset()));
        return tracker;
    }

    private long scanLiveMessages(
            QueueDataLog dataLog,
            QueueSegmentStateTracker tracker,
            List<QueuedMessage> live
    ) throws IOException {
        long[] maxOffset = {-1L};
        for (DataSegment segment : dataLog.segments()) {
            long segBase = segment.baseOffset();
            segment.scanRecords(dataCodec, decoded -> {
                if (decoded.queueOffset() > maxOffset[0]) {
                    maxOffset[0] = decoded.queueOffset();
                }
                if (tracker.registerRecoveredMessage(segBase, decoded.queueOffset())) {
                    live.add(decoded.message().asRedelivered());
                } else {
                    decoded.message().getPayload().release();
                }
            });
        }
        return maxOffset[0];
    }

    private static void reclaimEmptySegments(QueueDataLog dataLog, QueueSegmentStateTracker tracker)
            throws IOException {
        long protectedLast = dataLog.lastSegmentBaseOffset();
        for (long baseOffset : tracker.findReclaimableSegments(protectedLast)) {
            if (dataLog.deleteSegment(baseOffset)) {
                tracker.removeSegment(baseOffset);
            }
        }
    }
}
