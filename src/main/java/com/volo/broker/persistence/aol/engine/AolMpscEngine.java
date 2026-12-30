package com.volo.broker.persistence.aol.engine;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.checkpoint.CheckpointCapture;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.segment.QueueDataLog;
import com.volo.broker.persistence.aol.state.QueueSegmentStateTracker;
import com.volo.broker.persistence.aol.state.QueueStateJournal;
import com.volo.broker.persistence.aol.state.StateJournalSegment;
import com.volo.broker.persistence.aol.state.StateOpType;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Single-writer AOL engine coordinating append, acknowledge, and drop operations across all queues
 * via a lock-free {@link MpscQueue} and {@link MpscBatchWriter}.
 */
public final class AolMpscEngine implements AolStorageEngine {

    private final ConcurrentHashMap<String, QueueWriteState> queues = new ConcurrentHashMap<>();
    private final MpscBatchWriter writer;

    public AolMpscEngine(DataRecordCodec codec) {
        this(codec, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, FsyncMode.PARALLEL);
    }

    public AolMpscEngine(DataRecordCodec codec, FsyncMode fsyncMode) {
        this(codec, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, fsyncMode);
    }

    public AolMpscEngine(DataRecordCodec codec, BatchConfig batchConfig, BatchConfig ackBatchConfig) {
        this(codec, batchConfig, ackBatchConfig, FsyncMode.PARALLEL);
    }

    public AolMpscEngine(
            DataRecordCodec codec,
            BatchConfig batchConfig,
            BatchConfig ackBatchConfig,
            FsyncMode fsyncMode
    ) {
        this.writer = new MpscBatchWriter(queues, codec, batchConfig, ackBatchConfig, fsyncMode);
    }

    @Override
    public void registerQueue(
            String queuePath,
            QueueDataLog dataLog,
            QueueStateJournal stateJournal,
            QueueSegmentStateTracker stateTracker,
            long nextOffset
    ) {
        Objects.requireNonNull(queuePath, "queuePath");
        queues.put(queuePath, new QueueWriteState(dataLog, stateJournal, stateTracker, nextOffset));
    }

    @Override
    public void registerQueue(String queuePath, QueueDataLog dataLog, AolFile ackedFile, long nextOffset) {
        Objects.requireNonNull(queuePath, "queuePath");
        queues.put(queuePath, new QueueWriteState(dataLog, ackedFile, nextOffset));
    }

    @Override
    public void registerQueue(String queuePath, AolFile dataFile, AolFile ackedFile, long nextOffset) {
        Objects.requireNonNull(queuePath, "queuePath");
        queues.put(queuePath, new QueueWriteState(dataFile, ackedFile, nextOffset));
    }

    @Override
    public void unregisterQueue(String queuePath) {
        Objects.requireNonNull(queuePath, "queuePath");
        queues.remove(queuePath);
    }

    @Override
    public void setFsyncMode(FsyncMode mode) {
        writer.setFsyncMode(mode);
    }

    @Override
    public FsyncMode getFsyncMode() {
        return writer.fsyncMode();
    }

    @Override
    public void setBatchConfig(BatchConfig batchConfig) {
        writer.setBatchConfig(batchConfig);
    }

    @Override
    public void setAckBatchConfig(BatchConfig ackBatchConfig) {
        writer.setAckBatchConfig(ackBatchConfig);
    }

    public BatchConfig getBatchConfig() {
        return writer.batchConfig();
    }

    public BatchConfig getAckBatchConfig() {
        return writer.ackBatchConfig();
    }

    @Override
    public long getForceCount() {
        return writer.dataForceCount() + writer.ackForceCount();
    }

    @Override
    public long getDataForceCount() {
        return writer.dataForceCount();
    }

    @Override
    public long getAckForceCount() {
        return writer.ackForceCount();
    }

    @Override
    public CompletableFuture<WriteResult> append(String queuePath, QueuedMessage message) {
        Objects.requireNonNull(queuePath, "queuePath");
        Objects.requireNonNull(message, "message");
        CompletableFuture<WriteResult> future = new CompletableFuture<>();
        writer.submit(new AolWriteTask.DataTask(queuePath, message, future));
        return future;
    }

    @Override
    public CompletableFuture<Void> acknowledge(String queuePath, long queueOffset) {
        return submitStateTask(queuePath, queueOffset, StateOpType.ACK);
    }

    @Override
    public CompletableFuture<Void> drop(String queuePath, long queueOffset) {
        return submitStateTask(queuePath, queueOffset, StateOpType.DROP);
    }

    private CompletableFuture<Void> submitStateTask(String queuePath, long queueOffset, StateOpType opType) {
        Objects.requireNonNull(queuePath, "queuePath");
        CompletableFuture<Void> future = new CompletableFuture<>();
        writer.submit(new AolWriteTask.StateTask(queuePath, queueOffset, opType, future));
        return future;
    }

    @Override
    public CompletableFuture<CheckpointCapture> captureCheckpoint(String queuePath) {
        Objects.requireNonNull(queuePath, "queuePath");
        CompletableFuture<CheckpointCapture> future = new CompletableFuture<>();
        writer.submit(new AolWriteTask.CheckpointCaptureTask(queuePath, future));
        return future;
    }

    @Override
    public CompletableFuture<List<StateJournalSegment>> detachObsoleteStateSegments(
            String queuePath,
            long maxAppliedStateSeq
    ) {
        Objects.requireNonNull(queuePath, "queuePath");
        CompletableFuture<List<StateJournalSegment>> future = new CompletableFuture<>();
        writer.submit(new AolWriteTask.DetachObsoleteStateSegmentsTask(queuePath, maxAppliedStateSeq, future));
        return future;
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }
}
