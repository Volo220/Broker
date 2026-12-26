package com.volo.broker.persistence.aol.store;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.persistence.aol.api.MessageLogStorage;
import com.volo.broker.persistence.aol.api.RecoveryResult;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.engine.AolMpscEngine;
import com.volo.broker.persistence.aol.engine.AolStorageEngine;
import com.volo.broker.persistence.aol.engine.BatchConfig;
import com.volo.broker.persistence.aol.engine.FsyncMode;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateJournalRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateRecordCodec;
import com.volo.broker.persistence.aol.state.StateTailValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Append-Only Log (AOL) facade implementing {@link MessageLogStorage} over {@link AolMpscEngine}.
 */
public final class AolMessageLogStorage implements MessageLogStorage {

    private static final Logger log = LoggerFactory.getLogger(AolMessageLogStorage.class);

    private final QueueStorageRegistry registry;
    private final AolStorageOptions options;
    private final DataRecordCodec codec;
    private final SegmentTailValidator tailValidator;
    private final StateRecordCodec stateCodec;
    private final StateTailValidator stateTailValidator;
    private final QueueLogRecovery recovery;
    private final AolMpscEngine mpscEngine;
    private final ConcurrentHashMap<String, QueueLogHandle> openHandles = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Thread shutdownHook;
    private volatile boolean syncAck;

    public AolMessageLogStorage(Path baseDir) throws IOException { this(new QueueStorageRegistry(baseDir), AolStorageOptions.defaults()); }
    public AolMessageLogStorage(Path baseDir, boolean syncAck) throws IOException { this(new QueueStorageRegistry(baseDir), AolStorageOptions.withSyncAck(syncAck)); }
    public AolMessageLogStorage(Path baseDir, FsyncMode fsyncMode) throws IOException { this(new QueueStorageRegistry(baseDir), new AolStorageOptions(false, null, null, fsyncMode, null, null, null)); }
    public AolMessageLogStorage(Path baseDir, boolean syncAck, FsyncMode fsyncMode) throws IOException { this(new QueueStorageRegistry(baseDir), new AolStorageOptions(syncAck, null, null, fsyncMode, null, null, null)); }
    public AolMessageLogStorage(Path baseDir, boolean syncAck, BatchConfig batchConfig, BatchConfig ackBatchConfig, FsyncMode fsyncMode) throws IOException {
        this(new QueueStorageRegistry(baseDir), new AolStorageOptions(syncAck, batchConfig, ackBatchConfig, fsyncMode, null, null, null));
    }
    public AolMessageLogStorage(QueueStorageRegistry registry, boolean syncAck) throws IOException { this(registry, AolStorageOptions.withSyncAck(syncAck)); }
    public AolMessageLogStorage(QueueStorageRegistry registry, boolean syncAck, BatchConfig batchConfig, BatchConfig ackBatchConfig, FsyncMode fsyncMode) throws IOException {
        this(registry, new AolStorageOptions(syncAck, batchConfig, ackBatchConfig, fsyncMode, null, null, null));
    }
    public AolMessageLogStorage(QueueStorageRegistry registry, boolean syncAck, BatchConfig batchConfig, BatchConfig ackBatchConfig, FsyncMode fsyncMode, SegmentRolloverPolicy rolloverPolicy, PayloadAllocator payloadAllocator) throws IOException {
        this(registry, new AolStorageOptions(syncAck, batchConfig, ackBatchConfig, fsyncMode, rolloverPolicy, null, payloadAllocator));
    }
    public AolMessageLogStorage(QueueStorageRegistry registry, boolean syncAck, BatchConfig batchConfig, BatchConfig ackBatchConfig, FsyncMode fsyncMode, SegmentRolloverPolicy rolloverPolicy, StateJournalRolloverPolicy stateRolloverPolicy, PayloadAllocator payloadAllocator) throws IOException {
        this(registry, new AolStorageOptions(syncAck, batchConfig, ackBatchConfig, fsyncMode, rolloverPolicy, stateRolloverPolicy, payloadAllocator));
    }

    public AolMessageLogStorage(QueueStorageRegistry registry, AolStorageOptions options) throws IOException {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.codec = new DataRecordCodec(options.payloadAllocator());
        this.tailValidator = new SegmentTailValidator(codec);
        this.stateCodec = new StateRecordCodec();
        this.stateTailValidator = new StateTailValidator(stateCodec);
        this.recovery = new QueueLogRecovery(
                registry, options.dataRolloverPolicy(), options.stateRolloverPolicy(),
                codec, tailValidator, stateCodec, stateTailValidator);
        this.mpscEngine = new AolMpscEngine(
                codec, options.dataBatchConfig(), options.ackBatchConfig(), options.fsyncMode());
        this.syncAck = options.syncAck();
        this.shutdownHook = registerShutdownHook();
    }

    public void setFsyncMode(FsyncMode mode) { mpscEngine.setFsyncMode(mode); }
    public FsyncMode getFsyncMode() { return mpscEngine.getFsyncMode(); }
    public AolStorageEngine getBatchEngine() { return mpscEngine; }
    public AolMpscEngine getMpscEngine() { return mpscEngine; }
    public void setBatchConfig(BatchConfig batchConfig) { mpscEngine.setBatchConfig(batchConfig); }
    public void setBatchConfig(int maxBatchSize, long lingerMicros) { mpscEngine.setBatchConfig(new BatchConfig(maxBatchSize, lingerMicros)); }
    public void setAckBatchConfig(BatchConfig ackBatchConfig) { mpscEngine.setAckBatchConfig(ackBatchConfig); }
    public void setAckBatchConfig(int maxAckBatchSize, long ackLingerMicros) { mpscEngine.setAckBatchConfig(new BatchConfig(maxAckBatchSize, ackLingerMicros)); }
    public void setSyncAck(boolean syncAck) { this.syncAck = syncAck; }
    public boolean isSyncAck() { return syncAck; }
    public long getForceCount() { return mpscEngine.getForceCount(); }
    public long getDataForceCount() { return mpscEngine.getDataForceCount(); }
    public long getAckForceCount() { return mpscEngine.getAckForceCount(); }

    @Override
    public WriteResult append(String queuePath, QueuedMessage message) throws IOException {
        validateQueuePath(queuePath);
        Objects.requireNonNull(message, "message");
        ensureQueueRegistered(queuePath);
        try {
            return mpscEngine.append(queuePath, message).join();
        } catch (CompletionException ce) {
            throw unwrapIoException("append", ce);
        }
    }

    @Override
    public void acknowledge(String queuePath, long queueOffset) throws IOException {
        submitStateChange(queuePath, () -> mpscEngine.acknowledge(queuePath, queueOffset), "acknowledge");
    }

    @Override
    public void drop(String queuePath, long queueOffset) throws IOException {
        submitStateChange(queuePath, () -> mpscEngine.drop(queuePath, queueOffset), "drop");
    }

    @Override
    public RecoveryResult recover(String queuePath) throws IOException {
        validateQueuePath(queuePath);
        OptionalLong maybeId = registry.findId(queuePath);
        if (maybeId.isEmpty()) {
            log.info("No registry entry for queue '{}' — starting fresh.", queuePath);
            return RecoveryResult.empty();
        }
        Optional<QueueLogRecovery.RecoveredQueue> recoveredOpt = recovery.recover(maybeId.getAsLong(), queuePath);
        if (recoveredOpt.isEmpty()) {
            return RecoveryResult.empty();
        }
        QueueLogRecovery.RecoveredQueue rec = recoveredOpt.get();
        QueueLogHandle previous = openHandles.put(queuePath, rec.handle());
        mpscEngine.registerQueue(queuePath, rec.handle().dataLog(), rec.handle().stateJournal(),
                rec.tracker(), rec.result().nextQueueOffset());
        if (previous != null) {
            log.warn("Queue '{}' was already recovered — closing old files.", queuePath);
            previous.close();
        }
        log.info("Queue '{}' recovered: {} live messages, nextOffset={}, stateSeq={}",
                queuePath, rec.result().liveMessages().size(), rec.result().nextQueueOffset(), rec.stateSeq());
        return rec.result();
    }

    @Override
    public synchronized void deleteQueue(String queuePath) throws IOException {
        validateQueuePath(queuePath);
        mpscEngine.unregisterQueue(queuePath);
        QueueLogHandle handle = openHandles.remove(queuePath);
        if (handle != null) {
            handle.close();
        }
        OptionalLong maybeId = registry.findId(queuePath);
        if (maybeId.isPresent()) {
            long queueId = maybeId.getAsLong();
            registry.deleteQueueDirectory(queueId);
            registry.remove(queuePath);
            log.info("Deleted AOL directory and registry entry for queue '{}' (id={}).", queuePath, queueId);
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        removeShutdownHookQuietly();
        IOException firstError = closeEngineAndHandles();
        logShutdownStats();
        openHandles.clear();
        if (firstError != null) {
            throw firstError;
        }
    }

    private void submitStateChange(String queuePath, Supplier<CompletableFuture<Void>> action, String opName)
            throws IOException {
        validateQueuePath(queuePath);
        ensureQueueRegistered(queuePath);
        try {
            CompletableFuture<Void> fut = action.get();
            if (syncAck) {
                fut.join();
            }
        } catch (CompletionException ce) {
            throw unwrapIoException(opName, ce);
        }
    }

    private QueueLogHandle ensureQueueRegistered(String queuePath) throws IOException {
        QueueLogHandle existing = openHandles.get(queuePath);
        return existing != null ? existing : createQueueHandles(queuePath);
    }

    private synchronized QueueLogHandle createQueueHandles(String queuePath) throws IOException {
        QueueLogHandle existing = openHandles.get(queuePath);
        if (existing != null) {
            return existing;
        }
        long queueId = registry.getOrAllocateId(queuePath);
        registry.ensureQueueDirectories(queueId);
        QueueLogHandle.OpenedQueue opened = QueueLogHandle.openForWrite(
                registry.dataDir(queueId), registry.stateDir(queueId),
                options.dataRolloverPolicy(), options.stateRolloverPolicy(),
                codec, tailValidator, stateCodec, stateTailValidator);
        openHandles.put(queuePath, opened.handle());
        mpscEngine.registerQueue(queuePath, opened.handle().dataLog(), opened.handle().stateJournal(),
                opened.tracker(), opened.handle().dataLog().nextOffset());
        log.info("Registered new queue '{}' (id={}) in MPSC engine.", queuePath, queueId);
        return opened.handle();
    }

    private IOException closeEngineAndHandles() {
        IOException firstError = null;
        try {
            mpscEngine.close();
        } catch (IOException e) {
            log.warn("Error closing MPSC engine: {}", e.getMessage());
            firstError = e;
        }
        for (var entry : openHandles.entrySet()) {
            try {
                entry.getValue().close();
            } catch (IOException e) {
                log.warn("Error closing files for queue '{}': {}", entry.getKey(), e.getMessage());
                if (firstError == null) firstError = e;
            }
        }
        return firstError;
    }

    private void logShutdownStats() {
        long dataForces = getDataForceCount();
        long ackForces = getAckForceCount();
        log.info("""

                =======================================================
                [AOL Storage Shutdown] Fsync Statistics:
                  - Message data forces (segments)      : {}
                  - State journal forces (state/*.state): {}
                  - Total fsync force() calls           : {}
                =======================================================""",
                dataForces, ackForces, dataForces + ackForces);
    }

    private Thread registerShutdownHook() {
        Thread hook = new Thread(() -> {
            try {
                close();
            } catch (IOException e) {
                log.error("Error during AOL storage shutdown hook: {}", e.getMessage(), e);
            }
        }, "aol-storage-shutdown-hook");
        try {
            Runtime.getRuntime().addShutdownHook(hook);
        } catch (IllegalStateException ignored) {
        }
        return hook;
    }

    private void removeShutdownHookQuietly() {
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
        }
    }

    private static IOException unwrapIoException(String opName, CompletionException ce) {
        Throwable cause = ce.getCause();
        return cause instanceof IOException ioe ? ioe : new IOException("MPSC engine " + opName + " failed", cause);
    }

    private static void validateQueuePath(String queuePath) {
        if (queuePath == null || queuePath.isBlank()) {
            throw new IllegalArgumentException("queuePath must not be null or blank");
        }
    }
}
