package com.volo.broker.persistence.aol.store;

import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.segment.SegmentTailValidator;
import com.volo.broker.persistence.aol.segment.DataSegment;
import com.volo.broker.persistence.aol.segment.QueueDataLog;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;
import com.volo.broker.persistence.aol.state.QueueSegmentStateTracker;
import com.volo.broker.persistence.aol.state.QueueStateJournal;
import com.volo.broker.persistence.aol.state.StateJournalRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateRecordCodec;
import com.volo.broker.persistence.aol.state.StateTailValidator;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;

/**
 * Owns the open {@link QueueDataLog} and {@link QueueStateJournal} handles for one queue.
 */
final class QueueLogHandle implements Closeable {

    record OpenedQueue(QueueLogHandle handle, QueueSegmentStateTracker tracker) {}

    private final QueueDataLog dataLog;
    private final QueueStateJournal stateJournal;

    QueueLogHandle(QueueDataLog dataLog, QueueStateJournal stateJournal) {
        this.dataLog = dataLog;
        this.stateJournal = stateJournal;
    }

    static OpenedQueue openForWrite(
            Path dataDir,
            Path indexDir,
            Path stateDir,
            SegmentRolloverPolicy dataPolicy,
            SparseIndexPolicy indexPolicy,
            StateJournalRolloverPolicy statePolicy,
            DataRecordCodec dataCodec,
            SegmentTailValidator dataTailValidator,
            StateRecordCodec stateCodec,
            StateTailValidator stateTailValidator
    ) throws IOException {
        QueueDataLog dataLog = QueueDataLog.open(dataDir, indexDir, dataPolicy, indexPolicy, dataCodec, dataTailValidator);
        QueueStateJournal stateJournal = null;
        try {
            stateJournal = QueueStateJournal.open(stateDir, statePolicy, stateCodec, stateTailValidator);
            QueueSegmentStateTracker tracker = new QueueSegmentStateTracker();
            for (DataSegment segment : dataLog.segments()) {
                tracker.registerSegment(segment.baseOffset(), segment.isSealed());
            }
            return new OpenedQueue(new QueueLogHandle(dataLog, stateJournal), tracker);
        } catch (IOException | RuntimeException e) {
            closeQuietly(stateJournal, e);
            closeQuietly(dataLog, e);
            throw e;
        }
    }

    QueueDataLog dataLog() {
        return dataLog;
    }

    QueueStateJournal stateJournal() {
        return stateJournal;
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        try {
            dataLog.close();
        } catch (IOException e) {
            first = e;
        }
        try {
            stateJournal.close();
        } catch (IOException e) {
            if (first == null) first = e;
        }
        if (first != null) throw first;
    }

    static void closeQuietly(Closeable closeable, Throwable primary) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (IOException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }
}
