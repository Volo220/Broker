package com.volo.broker.persistence;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.volo.broker.broker.queue.BrokerQueue;
import com.volo.broker.broker.queue.settings.QueueSettings;
import com.volo.broker.persistence.aol.io.AtomicFileRenamer;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.dto.StoredQueueDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * File-based implementation of {@link QueueMetadataStore}.
 *
 * <p>Persists each queue's metadata into {@code <baseDir>/queues/<queueId>/queue.json}
 * using {@link QueueStorageRegistry} and atomic write-and-rename semantics.
 */
public class FileQueueMetadataStore implements QueueMetadataStore {

    private static final Logger log = LoggerFactory.getLogger(FileQueueMetadataStore.class);
    private static final String QUEUE_META_TMP_FILE = "queue.json.tmp";

    public record QueueMetadataRecord(
            long queueId,
            String queuePath,
            long createdAt,
            QueueSettings settings
    ) {}

    private final QueueStorageRegistry registry;
    private final ObjectMapper objectMapper;

    public FileQueueMetadataStore(Path baseDir) {
        this(new QueueStorageRegistry(baseDir), defaultObjectMapper());
    }

    public FileQueueMetadataStore(Path baseDir, ObjectMapper objectMapper) {
        this(new QueueStorageRegistry(baseDir, objectMapper), objectMapper);
    }

    public FileQueueMetadataStore(QueueStorageRegistry registry) {
        this(registry, defaultObjectMapper());
    }

    public FileQueueMetadataStore(QueueStorageRegistry registry, ObjectMapper objectMapper) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    @Override
    public void save(BrokerQueue queue) {
        Objects.requireNonNull(queue, "queue must not be null");
        save(queue.queuePath(), queue.settings());
    }

    @Override
    public void save(String queuePath, QueueSettings settings) {
        validateQueuePath(queuePath);
        Objects.requireNonNull(settings, "settings must not be null");

        long queueId = registry.getOrAllocateId(queuePath);
        Path queueDirectory = registry.queueDir(queueId);
        Path targetFile = registry.manifestFile(queueId);
        Path tmpFile = queueDirectory.resolve(QUEUE_META_TMP_FILE);

        try {
            Files.createDirectories(queueDirectory);

            QueueMetadataRecord record = new QueueMetadataRecord(
                    queueId,
                    queuePath,
                    System.currentTimeMillis(),
                    settings
            );

            byte[] jsonBytes = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(record);

            Files.write(tmpFile, jsonBytes,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.SYNC);

            AtomicFileRenamer.rename(tmpFile, targetFile);

            log.info("Persisted metadata for queue '{}' (id={}) to '{}'", queuePath, queueId, targetFile);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmpFile);
            } catch (IOException ignored) {}
            throw new UncheckedIOException("Failed to persist queue metadata for '" + queuePath + "'", e);
        }
    }

    @Override
    public void delete(String queuePath) {
        validateQueuePath(queuePath);
        OptionalLong maybeId = registry.findId(queuePath);
        if (maybeId.isEmpty()) {
            return;
        }

        long queueId = maybeId.getAsLong();
        Path metaFile = registry.manifestFile(queueId);
        try {
            boolean deleted = Files.deleteIfExists(metaFile);
            if (deleted) {
                log.info("Deleted metadata file for queue '{}' (id={})", queuePath, queueId);
            }
            if (!Files.exists(registry.dataDir(queueId)) && !Files.exists(registry.stateDir(queueId))) {
                registry.deleteQueueDirectory(queueId);
                registry.remove(queuePath);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete queue metadata for '" + queuePath + "'", e);
        }
    }

    @Override
    public List<StoredQueueDto> loadAll() {
        var entries = registry.allEntries();
        if (entries.isEmpty()) {
            return List.of();
        }

        List<StoredQueueDto> result = new ArrayList<>();
        for (var entry : entries.entrySet()) {
            Path metaFile = registry.manifestFile(entry.getValue());
            if (!Files.isRegularFile(metaFile)) {
                continue;
            }
            try {
                QueueMetadataRecord record = objectMapper.readValue(metaFile.toFile(), QueueMetadataRecord.class);
                result.add(new StoredQueueDto(record.queuePath(), record.settings()));
            } catch (IOException e) {
                log.error("Failed to load queue metadata from '{}': {}", metaFile, e.getMessage(), e);
            }
        }

        log.info("Loaded {} queue definition(s) from registry", result.size());
        return result;
    }

    @Override
    public Optional<QueueSettings> find(String queuePath) {
        validateQueuePath(queuePath);
        OptionalLong maybeId = registry.findId(queuePath);
        if (maybeId.isEmpty()) {
            return Optional.empty();
        }

        Path metaFile = registry.manifestFile(maybeId.getAsLong());
        if (!Files.isRegularFile(metaFile)) {
            return Optional.empty();
        }

        try {
            QueueMetadataRecord record = objectMapper.readValue(metaFile.toFile(), QueueMetadataRecord.class);
            return Optional.ofNullable(record.settings());
        } catch (IOException e) {
            log.error("Failed to read queue metadata from '{}': {}", metaFile, e.getMessage(), e);
            return Optional.empty();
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
