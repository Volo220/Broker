package com.volo.broker.persistence;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.MessageLogStorage;
import com.volo.broker.persistence.aol.api.RecoveryResult;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.dto.StoredMessageDto;
import com.volo.broker.persistence.dto.StoredQueueDto;
import com.volo.broker.broker.queue.settings.QueueSettings;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class AolMessageStoreTest {

    private final MessageLogStorage logStorage = mock(MessageLogStorage.class);
    private final QueueMetadataStore metadataStore = mock(QueueMetadataStore.class);
    private final AolMessageStore store = new AolMessageStore(logStorage, metadataStore);

    @Test
    @DisplayName("save returns QueuedMessage with assigned queueOffset and updates maxMessageId")
    void save_shouldReturnMessageWithAssignedQueueOffset() throws IOException {
        QueuedMessage msg = new QueuedMessage(
                15L, "hello".getBytes(), Map.of(), "orders.q", 1000L, false, 0);
        when(logStorage.append("orders.q", msg)).thenReturn(new WriteResult(7L, 128L));

        QueuedMessage saved = store.save("orders.q", msg);

        assertThat(saved.getQueueOffset()).isEqualTo(7L);
        assertThat(saved.hasQueueOffset()).isTrue();
        assertThat(saved.getMessageId()).isEqualTo(15L);
        assertThat(store.findMaxMessageId()).isEqualTo(15L);
    }

    @Test
    @DisplayName("delete forwards queuePath and queueOffset to MessageLogStorage.acknowledge")
    void delete_shouldAcknowledgeByQueuePathAndOffset() throws IOException {
        store.delete("orders.q", 42L);

        verify(logStorage).acknowledge("orders.q", 42L);
    }

    @Test
    @DisplayName("delete ignores negative queueOffset")
    void delete_shouldIgnoreNegativeOffset() throws IOException {
        store.delete("orders.q", -1L);

        verifyNoInteractions(logStorage);
    }

    @Test
    @DisplayName("deleteByQueuePath delegates to MessageLogStorage.deleteQueue")
    void deleteByQueuePath_shouldDelegateToDeleteQueue() throws IOException {
        store.deleteByQueuePath("orders.q");

        verify(logStorage).deleteQueue("orders.q");
    }

    @Test
    @DisplayName("loadAllPending preserves queueOffset and tracks maxMessageId")
    void loadAllPending_shouldPreserveQueueOffsetAndTrackMaxMessageId() throws IOException {
        QueuedMessage recovered = new QueuedMessage(
                99L, "data".getBytes(), Map.of(), "orders.q", 1000L, true, 1, 5L);
        when(metadataStore.loadAll()).thenReturn(List.of(new StoredQueueDto("orders.q", QueueSettings.defaults())));
        when(logStorage.recover("orders.q")).thenReturn(new RecoveryResult(List.of(recovered), 6L));

        List<StoredMessageDto> pending = store.loadAllPending();

        assertThat(pending).hasSize(1);
        assertThat(pending.get(0).message().getQueueOffset()).isEqualTo(5L);
        assertThat(store.findMaxMessageId()).isEqualTo(99L);
    }
}
