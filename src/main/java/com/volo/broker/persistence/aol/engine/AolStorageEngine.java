package com.volo.broker.persistence.aol.engine;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.checkpoint.CheckpointCapture;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.segment.QueueDataLog;
import com.volo.broker.persistence.aol.state.QueueSegmentStateTracker;
import com.volo.broker.persistence.aol.state.QueueStateJournal;
import com.volo.broker.persistence.aol.state.StateJournalSegment;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Common abstraction for batched single-writer AOL storage engines (e.g. MPSC).
 */
public interface AolStorageEngine extends Closeable {

    /**
     * Registers or updates a queue's segmented data log, framed state journal, and bitmap state tracker.
     */
    void registerQueue(
            String queuePath,
            QueueDataLog dataLog,
            QueueStateJournal stateJournal,
            QueueSegmentStateTracker stateTracker,
            long nextOffset
    );

    /**
     * Registers or updates a queue's segmented data log and ack file in the engine.
     */
    void registerQueue(String queuePath, QueueDataLog dataLog, AolFile ackedFile, long nextOffset);

    /**
     * Registers or updates a queue's single-file storage and initial offset in the engine.
     */
    void registerQueue(String queuePath, AolFile dataFile, AolFile ackedFile, long nextOffset);

    /**
     * Unregisters a queue from the engine.
     */
    void unregisterQueue(String queuePath);

    /**
     * Dynamically switches the fsync mode between SEQUENTIAL and PARALLEL.
     */
    void setFsyncMode(FsyncMode mode);

    /**
     * Returns the active fsync mode.
     */
    FsyncMode getFsyncMode();

    /**
     * Configures the micro-batching parameters for data writes.
     */
    void setBatchConfig(BatchConfig batchConfig);

    default void setBatchConfig(int maxBatchSize, long lingerMicros) {
        setBatchConfig(new BatchConfig(maxBatchSize, lingerMicros));
    }

    /**
     * Configures batching parameters for standalone ACK persistence.
     */
    void setAckBatchConfig(BatchConfig ackBatchConfig);

    default void setAckBatchConfig(int maxAckBatchSize, long ackLingerMicros) {
        setAckBatchConfig(new BatchConfig(maxAckBatchSize, ackLingerMicros));
    }

    /**
     * Submits a message to be written and persisted. Returns a future completed once durable.
     */
    CompletableFuture<WriteResult> append(String queuePath, QueuedMessage message);

    /**
     * Submits an acknowledgment to be persisted. Returns a future completed once durable.
     */
    CompletableFuture<Void> acknowledge(String queuePath, long queueOffset);

    /**
     * Submits a DROP transition to be persisted. Returns a future completed once durable.
     */
    default CompletableFuture<Void> drop(String queuePath, long queueOffset) {
        return acknowledge(queuePath, queueOffset);
    }

    /**
     * Returns total number of physical file force() calls performed by this engine.
     */
    long getForceCount();

    /**
     * Returns number of physical file force() calls performed for message data files.
     */
    default long getDataForceCount() {
        return 0L;
    }

    /**
     * Returns number of physical file force() calls performed for ack files.
     */
    default long getAckForceCount() {
        return 0L;
    }

    /**
     * Captures a consistent checkpoint snapshot on the writer thread after flushing any pending batch.
     */
    default CompletableFuture<CheckpointCapture> captureCheckpoint(String queuePath) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException("captureCheckpoint not supported"));
    }

    /**
     * Detaches sealed state journal segments whose records are all {@code <= maxAppliedStateSeq}.
     */
    default CompletableFuture<List<StateJournalSegment>> detachObsoleteStateSegments(
            String queuePath,
            long maxAppliedStateSeq
    ) {
        return CompletableFuture.completedFuture(List.of());
    }

    @Override
    void close() throws IOException;
}

