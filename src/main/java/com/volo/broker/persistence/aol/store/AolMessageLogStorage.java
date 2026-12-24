package com.volo.broker.persistence.aol.store;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.HeapPayloadAllocator;
import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.persistence.aol.api.MessageLogStorage;
import com.volo.broker.persistence.aol.api.RecoveryResult;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.engine.AolMpscEngine;
import com.volo.broker.persistence.aol.engine.AolStorageEngine;
import com.volo.broker.persistence.aol.engine.BatchConfig;
import com.volo.broker.persistence.aol.engine.FsyncMode;
import com.volo.broker.persistence.aol.io.AolFileChannel;
import com.volo.broker.persistence.aol.io.SegmentTailValidator;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.aol.segment.QueueDataLog;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Append-Only Log (AOL) implementation of {@link MessageLogStorage} powered by
 * a lock-free {@link AolMpscEngine} and parallel disk synchronization.
 */
public final class AolMessageLogStorage implements MessageLogStorage {

    private static final Logger log = LoggerFactory.getLogger(AolMessageLogStorage.class);

    private static final String ACKED_FILE_NAME  = "acked.bin";
    private static final int    ACKED_ENTRY_SIZE = Long.BYTES; // 8 bytes per offset

    public enum StorageEngineType {
        MPSC
    }

    private record QueueFiles(QueueDataLog dataLog, AolFileChannel ackedFile) implements Closeable {
        @Override
        public void close() throws IOException {
            IOException first = null;
            try {
                dataLog.close();
            } catch (IOException e) {
                first = e;
            }
            try {
                ackedFile.close();
            } catch (IOException e) {
                if (first == null) first = e;
            }
            if (first != null) throw first;
        }
    }

    private final QueueStorageRegistry registry;
    private final SegmentRolloverPolicy rolloverPolicy;
    private final DataRecordCodec codec;
    private final SegmentTailValidator tailValidator;
    private final AolMpscEngine mpscEngine;
    private final ConcurrentHashMap<String, QueueFiles> openFiles = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Thread shutdownHook;
    private volatile boolean syncAck = true;

    // ------------------------------------------------------------------ construction

    /**
     * Creates a new {@code AolMessageLogStorage} rooted at {@code baseDir} using the lock-free MPSC engine
     * with {@link FsyncMode#PARALLEL} by default.
     *
     * @param baseDir root directory for all queue message logs
     * @throws IOException if the root directory cannot be created
     */
    public AolMessageLogStorage(Path baseDir) throws IOException {
        this(new QueueStorageRegistry(baseDir), false, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, FsyncMode.PARALLEL);
    }

    public AolMessageLogStorage(Path baseDir, boolean syncAck) throws IOException {
        this(new QueueStorageRegistry(baseDir), syncAck, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, FsyncMode.PARALLEL);
    }

    public AolMessageLogStorage(Path baseDir, FsyncMode fsyncMode) throws IOException {
        this(new QueueStorageRegistry(baseDir), false, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, fsyncMode);
    }

    public AolMessageLogStorage(Path baseDir, boolean syncAck, FsyncMode fsyncMode) throws IOException {
        this(new QueueStorageRegistry(baseDir), syncAck, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, fsyncMode);
    }

    public AolMessageLogStorage(Path baseDir, boolean syncAck, BatchConfig batchConfig, BatchConfig ackBatchConfig, FsyncMode fsyncMode) throws IOException {
        this(new QueueStorageRegistry(baseDir), syncAck, batchConfig, ackBatchConfig, fsyncMode);
    }

    public AolMessageLogStorage(QueueStorageRegistry registry, boolean syncAck) throws IOException {
        this(registry, syncAck, BatchConfig.DEFAULT_DATA, BatchConfig.DEFAULT_ACK, FsyncMode.PARALLEL);
    }

    public AolMessageLogStorage(
            QueueStorageRegistry registry,
            boolean syncAck,
            BatchConfig batchConfig,
            BatchConfig ackBatchConfig,
            FsyncMode fsyncMode
    ) throws IOException {
        this(registry, syncAck, batchConfig, ackBatchConfig, fsyncMode,
                SegmentRolloverPolicy.DEFAULT, new HeapPayloadAllocator());
    }

    public AolMessageLogStorage(
            QueueStorageRegistry registry,
            boolean syncAck,
            BatchConfig batchConfig,
            BatchConfig ackBatchConfig,
            FsyncMode fsyncMode,
            SegmentRolloverPolicy rolloverPolicy,
            PayloadAllocator payloadAllocator
    ) throws IOException {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.rolloverPolicy = rolloverPolicy != null ? rolloverPolicy : SegmentRolloverPolicy.DEFAULT;
        PayloadAllocator allocator = payloadAllocator != null ? payloadAllocator : new HeapPayloadAllocator();
        this.codec = new DataRecordCodec(allocator);
        this.tailValidator = new SegmentTailValidator(codec);
        FsyncMode mode = fsyncMode != null ? fsyncMode : FsyncMode.PARALLEL;
        BatchConfig dataConfig = batchConfig != null ? batchConfig : BatchConfig.DEFAULT_DATA;
        BatchConfig ackConfig = ackBatchConfig != null ? ackBatchConfig : BatchConfig.DEFAULT_ACK;
        this.mpscEngine = new AolMpscEngine(codec, dataConfig, ackConfig, mode);
        this.syncAck = syncAck;

        this.shutdownHook = new Thread(() -> {
            try {
                close();
            } catch (IOException e) {
                log.error("Error during AOL storage shutdown hook: {}", e.getMessage(), e);
            }
        }, "aol-storage-shutdown-hook");
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // JVM is shutting down
        }
    }

    /**
     * Dynamically switches the fsync mode on the MPSC engine (SEQUENTIAL or PARALLEL).
     */
    public void setFsyncMode(FsyncMode mode) {
        mpscEngine.setFsyncMode(mode);
    }

    public FsyncMode getFsyncMode() {
        return mpscEngine.getFsyncMode();
    }

    public AolStorageEngine getBatchEngine() {
        return mpscEngine;
    }

    public AolMpscEngine getMpscEngine() {
        return mpscEngine;
    }

    public void setBatchConfig(BatchConfig batchConfig) {
        mpscEngine.setBatchConfig(batchConfig);
    }

    public void setBatchConfig(int maxBatchSize, long lingerMicros) {
        mpscEngine.setBatchConfig(new BatchConfig(maxBatchSize, lingerMicros));
    }

    public void setAckBatchConfig(BatchConfig ackBatchConfig) {
        mpscEngine.setAckBatchConfig(ackBatchConfig);
    }

    public void setAckBatchConfig(int maxAckBatchSize, long ackLingerMicros) {
        mpscEngine.setAckBatchConfig(new BatchConfig(maxAckBatchSize, ackLingerMicros));
    }

    /**
     * Sets whether consumer acknowledgments synchronously await disk fsync before returning.
     * When false, acks are queued lock-free and persisted in background batches without blocking consumers.
     */
    public void setSyncAck(boolean syncAck) {
        this.syncAck = syncAck;
    }

    public boolean isSyncAck() {
        return syncAck;
    }

    /**
     * Returns total number of physical file force() calls performed by the underlying MPSC engine.
     */
    public long getForceCount() {
        return mpscEngine.getForceCount();
    }

    /**
     * Returns number of physical file force() calls performed for message data files.
     */
    public long getDataForceCount() {
        return mpscEngine.getDataForceCount();
    }

    /**
     * Returns number of physical file force() calls performed for ack files.
     */
    public long getAckForceCount() {
        return mpscEngine.getAckForceCount();
    }

    @Override
    public WriteResult append(String queuePath, QueuedMessage message) throws IOException {
        validateQueuePath(queuePath);
        Objects.requireNonNull(message, "message");

        ensureQueueRegistered(queuePath);
        try {
            return mpscEngine.append(queuePath, message).join();
        } catch (CompletionException ce) {
            Throwable cause = ce.getCause();
            if (cause instanceof IOException ioe) throw ioe;
            throw new IOException("MPSC engine append failed", cause);
        }
    }

    @Override
    public void acknowledge(String queuePath, long queueOffset) throws IOException {
        validateQueuePath(queuePath);

        ensureQueueRegistered(queuePath);
        try {
            CompletableFuture<Void> fut = mpscEngine.acknowledge(queuePath, queueOffset);
            if (syncAck) {
                fut.join();
            }
        } catch (CompletionException ce) {
            Throwable cause = ce.getCause();
            if (cause instanceof IOException ioe) throw ioe;
            throw new IOException("MPSC engine acknowledge failed", cause);
        }
    }

    @Override
    public RecoveryResult recover(String queuePath) throws IOException {
        validateQueuePath(queuePath);

        OptionalLong maybeId = registry.findId(queuePath);
        if (maybeId.isEmpty()) {
            log.info("No registry entry for queue '{}' — starting fresh.", queuePath);
            return RecoveryResult.empty();
        }

        long queueId = maybeId.getAsLong();
        Path dataDir = registry.dataDir(queueId);
        Path ackedPath = registry.stateDir(queueId).resolve(ACKED_FILE_NAME);

        if (!Files.isDirectory(dataDir)) {
            log.info("No data directory for queue '{}' (id={}) — starting fresh.", queuePath, queueId);
            return RecoveryResult.empty();
        }

        registry.ensureQueueDirectories(queueId);

        QueueDataLog dataLog = QueueDataLog.open(dataDir, rolloverPolicy, codec, tailValidator);
        if (dataLog.isEmpty()) {
            dataLog.close();
            log.info("No data segments for queue '{}' (id={}) — starting fresh.", queuePath, queueId);
            return RecoveryResult.empty();
        }

        try {
            Set<Long> ackedOffsets = loadAckedOffsets(ackedPath);
            List<QueuedMessage> live = new ArrayList<>();
            long[] maxOffset = {-1L};

            dataLog.scanAll(decoded -> {
                if (decoded.queueOffset() > maxOffset[0]) {
                    maxOffset[0] = decoded.queueOffset();
                }
                if (ackedOffsets.contains(decoded.queueOffset())) {
                    decoded.message().getPayload().release();
                } else {
                    live.add(decoded.message().asRedelivered());
                }
            });

            long nextOffset = maxOffset[0] < 0 ? 0L : maxOffset[0] + 1;

            AolFileChannel ackedFile = Files.exists(ackedPath)
                    ? AolFileChannel.openExisting(ackedPath)
                    : AolFileChannel.createNew(ackedPath);

            QueueFiles qf = new QueueFiles(dataLog, ackedFile);
            QueueFiles previous = openFiles.put(queuePath, qf);
            mpscEngine.registerQueue(queuePath, dataLog, ackedFile, nextOffset);
            if (previous != null) {
                log.warn("Queue '{}' was already recovered — closing old files.", queuePath);
                previous.close();
            }

            log.info("Queue '{}' recovered: {} live messages, nextOffset={}", queuePath, live.size(), nextOffset);
            return new RecoveryResult(live, nextOffset);

        } catch (Exception e) {
            dataLog.close();
            throw e;
        }
    }

    @Override
    public synchronized void deleteQueue(String queuePath) throws IOException {
        validateQueuePath(queuePath);
        mpscEngine.unregisterQueue(queuePath);

        QueueFiles qf = openFiles.remove(queuePath);
        if (qf != null) {
            qf.close();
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

        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // JVM is already shutting down
        }

        IOException firstError = null;
        try {
            mpscEngine.close();
        } catch (IOException e) {
            log.warn("Error closing MPSC engine: {}", e.getMessage());
            firstError = e;
        }

        for (var entry : openFiles.entrySet()) {
            try {
                entry.getValue().close();
            } catch (IOException e) {
                log.warn("Error closing files for queue '{}': {}", entry.getKey(), e.getMessage());
                if (firstError == null) firstError = e;
            }
        }

        long dataForces = getDataForceCount();
        long ackForces = getAckForceCount();
        long totalForces = dataForces + ackForces;

        String statsMessage = String.format(
                """

                =======================================================
                [AOL Storage Shutdown] Fsync Statistics:
                  - Message data forces (segments)  : %d
                  - Ack forces (acked.bin)          : %d
                  - Total fsync force() calls       : %d
                =======================================================""",
                dataForces, ackForces, totalForces
        );

        log.info(statsMessage);

        openFiles.clear();
        if (firstError != null) throw firstError;
    }

    // ------------------------------------------------------------------ private: file lifecycle

    private QueueFiles ensureQueueRegistered(String queuePath) throws IOException {
        QueueFiles existing = openFiles.get(queuePath);
        if (existing != null) return existing;

        return createQueueFiles(queuePath);
    }

    private synchronized QueueFiles createQueueFiles(String queuePath) throws IOException {
        QueueFiles existing = openFiles.get(queuePath);
        if (existing != null) return existing;

        long queueId = registry.getOrAllocateId(queuePath);
        registry.ensureQueueDirectories(queueId);
        Path dataDir = registry.dataDir(queueId);
        Path ackedPath = registry.stateDir(queueId).resolve(ACKED_FILE_NAME);

        QueueDataLog dataLog = QueueDataLog.open(dataDir, rolloverPolicy, codec, tailValidator);
        AolFileChannel ackedFile = Files.exists(ackedPath)
                ? AolFileChannel.openExisting(ackedPath)
                : AolFileChannel.createNew(ackedPath);

        QueueFiles qf = new QueueFiles(dataLog, ackedFile);
        openFiles.put(queuePath, qf);
        mpscEngine.registerQueue(queuePath, dataLog, ackedFile, dataLog.nextOffset());
        log.info("Registered new queue '{}' (id={}) in MPSC engine.", queuePath, queueId);
        return qf;
    }

    private static Set<Long> loadAckedOffsets(Path ackedPath) throws IOException {
        if (!Files.exists(ackedPath)) {
            return Set.of();
        }
        byte[] bytes = Files.readAllBytes(ackedPath);
        int count = bytes.length / ACKED_ENTRY_SIZE;
        Set<Long> offsets = new HashSet<>(count * 2);
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        for (int i = 0; i < count; i++) {
            offsets.add(buf.getLong());
        }
        return offsets;
    }

    private static void validateQueuePath(String queuePath) {
        if (queuePath == null || queuePath.isBlank()) {
            throw new IllegalArgumentException("queuePath must not be null or blank");
        }
    }
}

