package com.volo.broker.persistence.aol.metadata;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.volo.broker.persistence.aol.io.AtomicFileRenamer;
import com.volo.broker.persistence.aol.io.DirectoryTreeDeleter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages {@code broker.meta} and maps logical queue paths to monotonic numeric {@code queueId}s.
 */
public final class QueueStorageRegistry {

    private static final int FORMAT_VERSION = 1;
    private static final String META_FILE_NAME = "broker.meta";
    private static final String META_TMP_FILE_NAME = "broker.meta.tmp";
    private static final String QUEUES_DIR_NAME = "queues";
    private static final String MANIFEST_FILE_NAME = "queue.json";

    public record BrokerMetaRecord(
            int version,
            long nextQueueId,
            Map<String, Long> queues
    ) {}

    private final Path baseDir;
    private final Path metaFile;
    private final Path metaTmpFile;
    private final Path queuesDir;
    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<String, Long> queueIds = new ConcurrentHashMap<>();
    private final AtomicLong nextQueueId = new AtomicLong(1L);

    public QueueStorageRegistry(Path baseDir) {
        this(baseDir, defaultObjectMapper());
    }

    public QueueStorageRegistry(Path baseDir, ObjectMapper objectMapper) {
        this.baseDir = Objects.requireNonNull(baseDir, "baseDir must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.metaFile = baseDir.resolve(META_FILE_NAME);
        this.metaTmpFile = baseDir.resolve(META_TMP_FILE_NAME);
        this.queuesDir = baseDir.resolve(QUEUES_DIR_NAME);
        loadExisting();
    }

    public OptionalLong findId(String queuePath) {
        validateQueuePath(queuePath);
        Long id = queueIds.get(queuePath);
        return id == null ? OptionalLong.empty() : OptionalLong.of(id);
    }

    public long getOrAllocateId(String queuePath) {
        validateQueuePath(queuePath);
        Long existing = queueIds.get(queuePath);
        if (existing != null) {
            return existing;
        }
        return allocateIdSynchronized(queuePath);
    }

    public synchronized void remove(String queuePath) {
        validateQueuePath(queuePath);
        if (queueIds.remove(queuePath) != null) {
            persistMeta();
        }
    }

    public Map<String, Long> allEntries() {
        return Map.copyOf(queueIds);
    }

    public static String formatQueueId(long queueId) {
        if (queueId <= 0) {
            throw new IllegalArgumentException("queueId must be > 0, got: " + queueId);
        }
        return "%08d".formatted(queueId);
    }

    public Path queueDir(long queueId) {
        return queuesDir.resolve(formatQueueId(queueId));
    }

    public Path manifestFile(long queueId) {
        return queueDir(queueId).resolve(MANIFEST_FILE_NAME);
    }

    public Path dataDir(long queueId) {
        return queueDir(queueId).resolve("data");
    }

    public Path stateDir(long queueId) {
        return queueDir(queueId).resolve("state");
    }

    public Path indexDir(long queueId) {
        return queueDir(queueId).resolve("index");
    }

    public Path checkpointDir(long queueId) {
        return queueDir(queueId).resolve("checkpoint");
    }

    public void ensureQueueDirectories(long queueId) throws IOException {
        Files.createDirectories(dataDir(queueId));
        Files.createDirectories(stateDir(queueId));
        Files.createDirectories(indexDir(queueId));
        Files.createDirectories(checkpointDir(queueId));
    }

    public void deleteQueueDirectory(long queueId) throws IOException {
        DirectoryTreeDeleter.deleteRecursively(queueDir(queueId));
    }

    private synchronized long allocateIdSynchronized(String queuePath) {
        Long existing = queueIds.get(queuePath);
        if (existing != null) {
            return existing;
        }

        long allocated = nextQueueId.getAndIncrement();
        queueIds.put(queuePath, allocated);
        try {
            persistMeta();
            return allocated;
        } catch (RuntimeException e) {
            queueIds.remove(queuePath, allocated);
            throw e;
        }
    }

    private void loadExisting() {
        if (!Files.isRegularFile(metaFile)) {
            return;
        }

        try {
            BrokerMetaRecord record = objectMapper.readValue(metaFile.toFile(), BrokerMetaRecord.class);
            long maxLoaded = 0L;
            if (record.queues() != null) {
                for (var entry : record.queues().entrySet()) {
                    if (entry.getKey() != null && entry.getValue() != null && entry.getValue() > 0) {
                        queueIds.put(entry.getKey(), entry.getValue());
                        maxLoaded = Math.max(maxLoaded, entry.getValue());
                    }
                }
            }
            nextQueueId.set(Math.max(record.nextQueueId(), maxLoaded + 1L));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load broker registry from " + metaFile, e);
        }
    }

    private void persistMeta() {
        try {
            Files.createDirectories(baseDir);
            BrokerMetaRecord snapshot = new BrokerMetaRecord(
                    FORMAT_VERSION,
                    nextQueueId.get(),
                    new HashMap<>(queueIds)
            );
            byte[] json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(snapshot);
            Files.write(metaTmpFile, json,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.SYNC);
            AtomicFileRenamer.rename(metaTmpFile, metaFile);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(metaTmpFile);
            } catch (IOException ignored) {}
            throw new UncheckedIOException("Failed to persist broker registry to " + metaFile, e);
        }
    }

    private static void validateQueuePath(String queuePath) {
        if (queuePath == null || queuePath.isBlank()) {
            throw new IllegalArgumentException("queuePath must not be null or blank");
        }
    }

    private static ObjectMapper defaultObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        mapper.setDefaultPropertyInclusion(JsonInclude.Include.NON_NULL);
        mapper.enable(SerializationFeature.INDENT_OUTPUT);
        return mapper;
    }
}
