package com.volo.broker.persistence;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.MessageLogStorage;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.dto.StoredMessageDto;

/**
 * Adapter between the broker persistence layer and the append-only log system.
 * Relies on {@code queueOffset} carried on {@link QueuedMessage} instead of an in-memory global index map.
 */
public class AolMessageStore implements MessageStore, Closeable {

    private final MessageLogStorage messageLogStorage;
    private final QueueMetadataStore queueMetadataStore;
    private final AtomicLong maxMessageId = new AtomicLong(0L);

    public AolMessageStore(MessageLogStorage messageLogStorage, QueueMetadataStore queueMetadataStore) {
        this.messageLogStorage = Objects.requireNonNull(messageLogStorage, "messageLogStorage must not be null");
        this.queueMetadataStore = Objects.requireNonNull(queueMetadataStore, "queueMetadataStore must not be null");
    }

    @Override
    public QueuedMessage save(String queuePath, QueuedMessage message) {
        try {
            WriteResult result = messageLogStorage.append(queuePath, message);

            long msgId = message.getMessageId();
            maxMessageId.updateAndGet(curr -> Math.max(curr, msgId));
            return message.withQueueOffset(result.queueOffset());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist message to AOL", e);
        }
    }

    @Override
    public void delete(String queuePath, long queueOffset) {
        if (queuePath == null || queuePath.isBlank() || queueOffset < 0) {
            return;
        }

        try {
            messageLogStorage.acknowledge(queuePath, queueOffset);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to acknowledge message in AOL", e);
        }
    }

    @Override
    public void deleteByQueuePath(String queuePath) {
        if (queuePath == null || queuePath.isBlank()) {
            return;
        }

        try {
            messageLogStorage.deleteQueue(queuePath);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete queue from AOL: " + queuePath, e);
        }
    }

    @Override
    public List<StoredMessageDto> loadAllPending() {
        List<StoredMessageDto> result = new ArrayList<>();

        for (var queueDto : queueMetadataStore.loadAll()) {
            String queuePath = queueDto.queuePath();

            try {
                var state = messageLogStorage.recover(queuePath);

                for (var msg : state.liveMessages()) {
                    long msgId = msg.getMessageId();
                    maxMessageId.updateAndGet(curr -> Math.max(curr, msgId));
                    result.add(new StoredMessageDto(queuePath, msg));
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Recovery failed for queue: " + queuePath, e);
            }
        }
        return result;
    }

    @Override
    public long findMaxMessageId() {
        return maxMessageId.get();
    }

    @Override
    public void close() throws IOException {
        messageLogStorage.close();
    }
}
