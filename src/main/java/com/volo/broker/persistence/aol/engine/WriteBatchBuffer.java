package com.volo.broker.persistence.aol.engine;

import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.io.AolFile;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Accumulates dirty files, pending futures, and post-fsync removals for one micro-batch.
 */
final class WriteBatchBuffer {

    record PendingWrite(CompletableFuture<WriteResult> future, long offset, long physPos) {}
    record CommittedRemoval(QueueWriteState state, long queueOffset) {}

    private final Set<AolFile> dirtyDataFiles = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<AolFile> dirtyStateFiles = Collections.newSetFromMap(new IdentityHashMap<>());
    private final List<PendingWrite> pendingWrites = new ArrayList<>();
    private final List<CompletableFuture<Void>> pendingAcks = new ArrayList<>();
    private final List<CommittedRemoval> committedRemovals = new ArrayList<>();
    private long firstPendingWriteNanos;
    private long firstPendingAckNanos;

    void recordDataWrite(
            AolFile writtenFile,
            AolFile sealedFile,
            CompletableFuture<WriteResult> future,
            long offset,
            long physPos
    ) {
        if (sealedFile != null) {
            dirtyDataFiles.add(sealedFile);
        }
        dirtyDataFiles.add(writtenFile);
        pendingWrites.add(new PendingWrite(future, offset, physPos));
    }

    void recordStateWrite(
            AolFile writtenFile,
            AolFile sealedFile,
            CompletableFuture<Void> future,
            QueueWriteState trackerOwner,
            long queueOffset
    ) {
        if (sealedFile != null) {
            dirtyStateFiles.add(sealedFile);
        }
        dirtyStateFiles.add(writtenFile);
        if (trackerOwner != null) {
            committedRemovals.add(new CommittedRemoval(trackerOwner, queueOffset));
        }
        if (future != null) {
            pendingAcks.add(future);
        }
    }

    boolean isEmpty() {
        return dirtyDataFiles.isEmpty()
                && dirtyStateFiles.isEmpty()
                && pendingWrites.isEmpty()
                && pendingAcks.isEmpty()
                && committedRemovals.isEmpty();
    }

    int dataFileCount() {
        return dirtyDataFiles.size();
    }

    int stateFileCount() {
        return dirtyStateFiles.size();
    }

    Set<AolFile> allDirtyFiles() {
        Set<AolFile> allDirty = Collections.newSetFromMap(new IdentityHashMap<>());
        allDirty.addAll(dirtyDataFiles);
        allDirty.addAll(dirtyStateFiles);
        return allDirty;
    }

    List<CommittedRemoval> committedRemovals() {
        return committedRemovals;
    }

    void updateTimestamps(long now) {
        if (!pendingWrites.isEmpty() && firstPendingWriteNanos == 0L) {
            firstPendingWriteNanos = now;
        }
        if (!pendingAcks.isEmpty() && firstPendingAckNanos == 0L) {
            firstPendingAckNanos = now;
        }
    }

    /**
     * Returns remaining wait time in nanos before the current batch must be flushed,
     * or {@code -1L} if the batch is already due for an immediate commit.
     */
    long remainingWaitNanos(BatchConfig dataConfig, BatchConfig ackConfig, long now) {
        if (!pendingWrites.isEmpty()) {
            long limit = TimeUnit.MICROSECONDS.toNanos(dataConfig.lingerMicros());
            long elapsed = now - firstPendingWriteNanos;
            boolean due = pendingWrites.size() >= dataConfig.maxBatchSize()
                    || elapsed >= limit
                    || dataConfig.lingerMicros() <= 0;
            return due ? -1L : limit - elapsed;
        }
        if (!pendingAcks.isEmpty()) {
            long limit = TimeUnit.MICROSECONDS.toNanos(ackConfig.lingerMicros());
            long elapsed = now - firstPendingAckNanos;
            boolean due = pendingAcks.size() >= ackConfig.maxBatchSize() || elapsed >= limit;
            return due ? -1L : limit - elapsed;
        }
        return 0L;
    }

    boolean shouldCommitAfterDrain(
            BatchConfig dataConfig,
            BatchConfig ackConfig,
            int drained,
            boolean running,
            boolean hasPending,
            long now
    ) {
        if (!running && (drained == 0 || !hasPending)) {
            return true;
        }
        if (!pendingWrites.isEmpty()) {
            return remainingWaitNanos(dataConfig, ackConfig, now) < 0 || drained == 0;
        }
        if (!pendingAcks.isEmpty()) {
            return remainingWaitNanos(dataConfig, ackConfig, now) < 0 || drained == 0;
        }
        return false;
    }

    void completeAll() {
        for (PendingWrite pw : pendingWrites) {
            pw.future().complete(new WriteResult(pw.offset(), pw.physPos()));
        }
        for (CompletableFuture<Void> af : pendingAcks) {
            af.complete(null);
        }
    }

    void failAll(Throwable cause) {
        for (PendingWrite pw : pendingWrites) {
            pw.future().completeExceptionally(cause);
        }
        for (CompletableFuture<Void> af : pendingAcks) {
            af.completeExceptionally(cause);
        }
    }

    void clear() {
        dirtyDataFiles.clear();
        dirtyStateFiles.clear();
        pendingWrites.clear();
        pendingAcks.clear();
        committedRemovals.clear();
        firstPendingWriteNanos = 0L;
        firstPendingAckNanos = 0L;
    }
}
