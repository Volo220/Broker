package com.volo.broker.persistence.aol.checkpoint;

import com.volo.broker.persistence.aol.engine.AolStorageEngine;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.aol.state.StateJournalSegment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Coordinates periodic and on-demand queue checkpointing and off-thread state-segment pruning.
 */
public final class AolCheckpointCoordinator {

    private static final Logger log = LoggerFactory.getLogger(AolCheckpointCoordinator.class);

    private record QueueProgress(long lastGeneration, long lastAppliedStateSeq, long lastCheckpointMillis) {}

    private final QueueStorageRegistry registry;
    private final AolStorageEngine engine;
    private final CheckpointStore store;
    private final CheckpointPolicy policy;
    private final ConcurrentHashMap<String, QueueProgress> progressByQueue = new ConcurrentHashMap<>();

    public AolCheckpointCoordinator(
            QueueStorageRegistry registry,
            AolStorageEngine engine,
            CheckpointStore store,
            CheckpointPolicy policy
    ) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.store = Objects.requireNonNull(store, "store");
        this.policy = Objects.requireNonNull(policy, "policy");
    }

    public void onQueueRecovered(String queuePath, Optional<CheckpointSnapshot> snapshot) {
        long now = System.currentTimeMillis();
        if (snapshot.isPresent()) {
            CheckpointSnapshot snap = snapshot.get();
            progressByQueue.put(queuePath, new QueueProgress(snap.generation(), snap.lastAppliedStateSeq(), now));
        } else {
            progressByQueue.put(queuePath, new QueueProgress(0L, -1L, now));
        }
    }

    public void onQueueRemoved(String queuePath) {
        progressByQueue.remove(queuePath);
    }

    public boolean checkpointQueue(String queuePath, boolean force) throws IOException {
        OptionalLong maybeId = registry.findId(queuePath);
        if (maybeId.isEmpty()) {
            return false;
        }
        CheckpointCapture capture = captureState(queuePath);
        QueueProgress prev = progressByQueue.computeIfAbsent(
                queuePath, k -> new QueueProgress(0L, -1L, System.currentTimeMillis()));

        long now = System.currentTimeMillis();
        if (!force && !shouldCheckpoint(capture, prev, now)) {
            return false;
        }

        long nextGen = prev.lastGeneration() + 1L;
        CheckpointSnapshot snapshot = CheckpointSnapshot.of(
                nextGen, now, capture.lastAppliedStateSeq(), capture.nextQueueOffset(), capture.segments());
        store.write(registry.checkpointDir(maybeId.getAsLong()), snapshot, policy.maxRetainedSnapshots());

        int pruned = pruneDetachedSegments(queuePath, snapshot.lastAppliedStateSeq());
        progressByQueue.put(queuePath, new QueueProgress(nextGen, snapshot.lastAppliedStateSeq(), now));
        log.info("Checkpoint created for queue '{}' (gen={}, lastStateSeq={}, prunedStateSegments={})",
                queuePath, nextGen, snapshot.lastAppliedStateSeq(), pruned);
        return true;
    }

    public int checkpointAllDue(Collection<String> openQueues) {
        int created = 0;
        for (String queuePath : openQueues) {
            try {
                if (checkpointQueue(queuePath, false)) {
                    created++;
                }
            } catch (Exception e) {
                log.warn("Checkpoint failed for queue '{}': {}", queuePath, e.getMessage());
            }
        }
        return created;
    }

    private boolean shouldCheckpoint(CheckpointCapture capture, QueueProgress prev, long now) {
        if (capture.lastAppliedStateSeq() <= prev.lastAppliedStateSeq()) {
            return false;
        }
        long elapsed = Math.max(0L, now - prev.lastCheckpointMillis());
        return policy.isDue(capture.stateJournalBytes(), elapsed);
    }

    private CheckpointCapture captureState(String queuePath) throws IOException {
        try {
            return engine.captureCheckpoint(queuePath).join();
        } catch (CompletionException ce) {
            throw unwrapIo("captureCheckpoint", ce);
        }
    }

    private int pruneDetachedSegments(String queuePath, long maxAppliedStateSeq) {
        if (maxAppliedStateSeq < 0L) {
            return 0;
        }
        List<StateJournalSegment> detached;
        try {
            detached = engine.detachObsoleteStateSegments(queuePath, maxAppliedStateSeq).join();
        } catch (Exception e) {
            log.warn("Failed to detach obsolete state segments for '{}': {}", queuePath, e.getMessage());
            return 0;
        }
        int deleted = 0;
        for (StateJournalSegment segment : detached) {
            try {
                segment.close();
                if (Files.deleteIfExists(segment.path())) {
                    deleted++;
                }
            } catch (IOException e) {
                log.warn("Failed to delete obsolete state segment '{}': {}", segment.path(), e.getMessage());
            }
        }
        return deleted;
    }

    private static IOException unwrapIo(String op, CompletionException ce) {
        Throwable cause = ce.getCause();
        return cause instanceof IOException ioe ? ioe : new IOException("Engine " + op + " failed", cause);
    }
}
