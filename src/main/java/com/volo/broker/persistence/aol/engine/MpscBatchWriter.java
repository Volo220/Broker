package com.volo.broker.persistence.aol.engine;

import com.volo.broker.persistence.aol.codec.DataRecordCodec;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Single background writer loop that drains {@link MpscQueue} micro-batches, forces dirty files,
 * completes caller futures, and reclaims empty sealed data segments after the durability barrier.
 */
final class MpscBatchWriter implements Closeable {

    private final ConcurrentHashMap<String, QueueWriteState> queues;
    private final MpscQueue<AolWriteTask> queue;
    private final DataRecordCodec codec;
    private final Thread writerThread;

    private volatile BatchConfig batchConfig;
    private volatile BatchConfig ackBatchConfig;
    private volatile FsyncStrategy fsyncStrategy;
    private volatile FsyncMode fsyncMode;
    private volatile Throwable failure;
    private volatile boolean running = true;

    private final AtomicLong dataForceCount = new AtomicLong();
    private final AtomicLong ackForceCount = new AtomicLong();

    MpscBatchWriter(
            ConcurrentHashMap<String, QueueWriteState> queues,
            DataRecordCodec codec,
            BatchConfig batchConfig,
            BatchConfig ackBatchConfig,
            FsyncMode fsyncMode
    ) {
        this.queues = queues;
        this.codec = Objects.requireNonNull(codec, "codec");
        this.batchConfig = Objects.requireNonNull(batchConfig, "batchConfig");
        this.ackBatchConfig = Objects.requireNonNull(ackBatchConfig, "ackBatchConfig");
        this.fsyncMode = Objects.requireNonNull(fsyncMode, "fsyncMode");
        this.fsyncStrategy = createStrategy(fsyncMode);
        this.queue = new MpscQueue<>();

        this.writerThread = new Thread(this::writerLoop, "aol-mpsc-writer");
        this.writerThread.setDaemon(true);
        this.queue.setConsumerThread(this.writerThread);
        this.writerThread.start();
    }

    void submit(AolWriteTask task) {
        Throwable f = failure;
        if (f != null) {
            throw new IllegalStateException("AOL MPSC engine is in FAILED state", f);
        }
        queue.offer(task);
    }

    synchronized void setFsyncMode(FsyncMode mode) {
        Objects.requireNonNull(mode, "mode");
        if (this.fsyncMode == mode) {
            return;
        }
        FsyncStrategy old = this.fsyncStrategy;
        this.fsyncStrategy = createStrategy(mode);
        this.fsyncMode = mode;
        closeStrategyQuietly(old);
    }

    FsyncMode fsyncMode() {
        return fsyncMode;
    }

    void setBatchConfig(BatchConfig batchConfig) {
        this.batchConfig = Objects.requireNonNull(batchConfig, "config");
    }

    BatchConfig batchConfig() {
        return batchConfig;
    }

    void setAckBatchConfig(BatchConfig ackBatchConfig) {
        this.ackBatchConfig = Objects.requireNonNull(ackBatchConfig, "config");
    }

    BatchConfig ackBatchConfig() {
        return ackBatchConfig;
    }

    long dataForceCount() {
        return dataForceCount.get();
    }

    long ackForceCount() {
        return ackForceCount.get();
    }

    private void writerLoop() {
        WriteBatchBuffer batch = new WriteBatchBuffer();
        while (running || queue.hasPending()) {
            try {
                runIteration(batch);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Throwable t) {
                recordFailure(t);
            }
        }
        commitBatch(batch);
    }

    private void runIteration(WriteBatchBuffer batch) throws InterruptedException {
        long waitNanos = batch.remainingWaitNanos(batchConfig, ackBatchConfig, System.nanoTime());
        if (waitNanos < 0L) {
            commitBatch(batch);
            waitNanos = 0L;
        }
        int drained = queue.drainBatch(task -> processTask(task, batch), batchConfig.maxBatchSize(), waitNanos);
        long now = System.nanoTime();
        batch.updateTimestamps(now);
        if (batch.shouldCommitAfterDrain(batchConfig, ackBatchConfig, drained, running, queue.hasPending(), now)) {
            commitBatch(batch);
        }
    }

    private void processTask(AolWriteTask task, WriteBatchBuffer batch) {
        try {
            if (failure != null) {
                task.fail(failure);
                return;
            }
            QueueWriteState state = queues.get(task.queuePath());
            if (state == null) {
                throw new IllegalStateException("Queue not registered in MPSC engine: " + task.queuePath());
            }
            switch (task) {
                case AolWriteTask.DataTask dt -> state.appendData(dt.message(), dt.future(), codec, batch);
                case AolWriteTask.StateTask st -> state.appendState(st.opType(), st.queueOffset(), st.future(), batch);
                case AolWriteTask.CheckpointCaptureTask ct -> handleCapture(ct, state, batch);
                case AolWriteTask.DetachObsoleteStateSegmentsTask dt ->
                        dt.future().complete(state.detachObsoleteStateSegments(dt.maxAppliedStateSeq()));
            }
        } catch (Throwable t) {
            recordFailure(t);
            task.fail(t);
        }
    }

    private void handleCapture(
            AolWriteTask.CheckpointCaptureTask ct,
            QueueWriteState state,
            WriteBatchBuffer batch
    ) {
        if (!batch.isEmpty()) {
            commitBatch(batch);
        }
        if (failure != null) {
            ct.fail(failure);
            return;
        }
        ct.future().complete(state.captureCheckpoint());
    }

    private void commitBatch(WriteBatchBuffer batch) {
        if (batch.isEmpty()) {
            return;
        }
        try {
            if (failure != null) {
                batch.failAll(failure);
                return;
            }
            int dataFiles = batch.dataFileCount();
            int stateFiles = batch.stateFileCount();
            fsyncStrategy.force(batch.allDirtyFiles());
            dataForceCount.addAndGet(dataFiles);
            ackForceCount.addAndGet(stateFiles);
            batch.completeAll();
            applyCommittedRemovals(batch);
        } catch (Throwable t) {
            recordFailure(t);
            batch.failAll(t);
        } finally {
            batch.clear();
        }
    }

    private void applyCommittedRemovals(WriteBatchBuffer batch) {
        var removals = batch.committedRemovals();
        if (removals.isEmpty()) {
            return;
        }
        Set<QueueWriteState> candidates = Collections.newSetFromMap(new IdentityHashMap<>());
        for (var removal : removals) {
            if (removal.state().markRemoved(removal.queueOffset()).isPresent()) {
                candidates.add(removal.state());
            }
        }
        candidates.forEach(QueueWriteState::reclaimEmptySegments);
    }

    private void recordFailure(Throwable t) {
        if (this.failure == null) {
            this.failure = t;
        }
    }

    private static FsyncStrategy createStrategy(FsyncMode mode) {
        return mode == FsyncMode.PARALLEL ? new ParallelFsyncStrategy() : new SequentialFsyncStrategy();
    }

    private static void closeStrategyQuietly(FsyncStrategy strategy) {
        if (strategy == null) {
            return;
        }
        try {
            strategy.close();
        } catch (Exception ignored) {
        }
    }

    @Override
    public void close() throws IOException {
        running = false;
        queue.stop();
        joinWriterThread();
        fsyncStrategy.close();
        Throwable f = failure;
        if (f instanceof IOException ioe) {
            throw ioe;
        }
        if (f != null) {
            throw new IOException("MPSC engine encountered fatal error", f);
        }
    }

    private void joinWriterThread() {
        boolean interrupted = false;
        while (true) {
            try {
                writerThread.join();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
