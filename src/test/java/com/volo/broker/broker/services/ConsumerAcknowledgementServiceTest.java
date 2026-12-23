package com.volo.broker.broker.services;

import com.volo.broker.TestConsumerChannel;
import com.volo.broker.TestMessages;
import com.volo.broker.TestQueueSettings;
import com.volo.broker.broker.command.model.AckCommand;
import com.volo.broker.broker.command.model.NackCommand;
import com.volo.broker.broker.dispatch.QueueDispatchScheduler;
import com.volo.broker.broker.queue.InMemoryQueueManager;
import com.volo.broker.broker.queue.QueueManager;
import com.volo.broker.broker.router.QueuePath;
import com.volo.broker.broker.subscription.DefaultSubscriptionManager;
import com.volo.broker.broker.subscription.Subscription;
import com.volo.broker.broker.subscription.SubscriptionManager;
import com.volo.broker.persistence.MessageStore;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ConsumerAcknowledgementServiceTest {

    private final QueueManager queueManager = new InMemoryQueueManager();
    private final SubscriptionManager subscriptionManager = new DefaultSubscriptionManager();
    private final QueueDispatchScheduler dispatchScheduler = mock(QueueDispatchScheduler.class);
    private final MessageStore messageStore = mock(MessageStore.class);
    private final MessageLifecycleService lifecycleService = new MessageLifecycleService(messageStore);

    private final ConsumerAcknowledgementService service = new ConsumerAcknowledgementService(
            subscriptionManager,
            queueManager,
            dispatchScheduler,
            lifecycleService
    );

    @Test
    void ack_shouldRemoveInflightAndCompleteMessage() {
        queueManager.declare(QueuePath.of("orders.created"), TestQueueSettings.reliable());

        TestConsumerChannel channel = new TestConsumerChannel();
        subscriptionManager.register("orders.created", channel, 10);

        Subscription subscription = subscriptionManager.findByConsumerTag(channel.consumerTag())
                .orElseThrow();

        subscription.track(1L, TestMessages.persistedMessage(100, 10L));

        service.ack(new AckCommand(channel.consumerTag(), 1L, 100L));

        assertThat(subscription.getInFlightTracker().size()).isZero();
        verify(messageStore).delete("orders.created", 10L);
        verify(dispatchScheduler).signal("orders.created");
    }

    @Test
    void ack_shouldIgnoreUnknownDeliveryTag() {
        queueManager.declare(QueuePath.of("orders.created"), TestQueueSettings.reliable());

        TestConsumerChannel channel = new TestConsumerChannel();
        subscriptionManager.register("orders.created", channel, 10);

        service.ack(new AckCommand(channel.consumerTag(), 999L, 100L));

        verifyNoInteractions(messageStore);
        verifyNoInteractions(dispatchScheduler);
    }

    @Test
    void nackWithRequeue_shouldRequeueMessage() {
        queueManager.declare(QueuePath.of("orders.created"), TestQueueSettings.reliable());

        TestConsumerChannel channel = new TestConsumerChannel();
        subscriptionManager.register("orders.created", channel, 10);

        Subscription subscription = subscriptionManager.findByConsumerTag(channel.consumerTag())
                .orElseThrow();

        subscription.track(1L, TestMessages.message(100));

        service.nack(new NackCommand(channel.consumerTag(), 1L, 100L, true));

        assertThat(queueManager.require("orders.created").size()).isEqualTo(1);
        verify(messageStore, never()).delete(anyString(), anyLong());
        verify(dispatchScheduler).signal("orders.created");
    }

    @Test
    void nackWithoutRequeue_shouldCompleteMessage() {
        queueManager.declare(QueuePath.of("orders.created"), TestQueueSettings.reliable());

        TestConsumerChannel channel = new TestConsumerChannel();
        subscriptionManager.register("orders.created", channel, 10);

        Subscription subscription = subscriptionManager.findByConsumerTag(channel.consumerTag())
                .orElseThrow();

        subscription.track(1L, TestMessages.persistedMessage(100, 11L));

        service.nack(new NackCommand(channel.consumerTag(), 1L, 100L, false));

        assertThat(queueManager.require("orders.created").size()).isZero();
        verify(messageStore).delete("orders.created", 11L);
        verify(dispatchScheduler).signal("orders.created");
    }
}