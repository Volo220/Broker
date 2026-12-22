package com.volo.broker.transport.grpc.adapter;

import com.volo.broker.TestMessages;
import com.volo.broker.TestStreamObserver;
import com.volo.broker.broker.message.MessageDelivery;
import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.transport.grpc.codec.outbound.ConsumerFrame;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class GrpcConsumerChannelAdapterTest {

    @Mock
    private StreamObserver<ConsumerFrame> responseObserver;

    private GrpcConsumerChannelAdapter adapter;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        adapter = new GrpcConsumerChannelAdapter(responseObserver);
    }

    @Test
    void send_shouldSendDeliveryResponse() {
        TestStreamObserver<ConsumerFrame> observer = new TestStreamObserver<>();
        GrpcConsumerChannelAdapter adapter = new GrpcConsumerChannelAdapter(observer);

        adapter.send(MessageDelivery.of(10L, TestMessages.message(100)));

        ConsumerFrame frame = observer.singleValue();
        assertThat(frame).isInstanceOf(ConsumerFrame.Delivery.class);
        ConsumerFrame.Delivery delivery = (ConsumerFrame.Delivery) frame;

        assertThat(delivery.delivery().deliveryTag()).isEqualTo(10L);
        assertThat(delivery.delivery().message().getMessageId()).isEqualTo(100L);
    }

    @Test
    void close_shouldCompleteObserver() {
        TestStreamObserver<ConsumerFrame> observer = new TestStreamObserver<>();
        GrpcConsumerChannelAdapter adapter = new GrpcConsumerChannelAdapter(observer);

        adapter.close("test");

        assertThat(observer.completed()).isTrue();
        assertThat(adapter.canAcceptMore()).isFalse();
    }

    @Test
    void send_shouldIgnoreMessageAfterClose() {
        TestStreamObserver<ConsumerFrame> observer = new TestStreamObserver<>();
        GrpcConsumerChannelAdapter adapter = new GrpcConsumerChannelAdapter(observer);

        adapter.close("test");
        adapter.send(MessageDelivery.of(10L, TestMessages.message(100)));

        assertThat(observer.values()).isEmpty();
    }

    @Test
    void testConsumerTag_NotEmpty() {
        String tag = adapter.consumerTag();
        assertNotNull(tag);
        assertFalse(tag.isEmpty());
    }

    @Test
    void testConsumerTag_ConsistentAcrossCalls() {
        String tag1 = adapter.consumerTag();
        String tag2 = adapter.consumerTag();
        assertEquals(tag1, tag2);
    }

    @Test
    void testCanAcceptMore_InitiallyTrue() {
        assertTrue(adapter.canAcceptMore());
    }

    @Test
    void testCanAcceptMore_FalseAfterClose() {
        adapter.close("test-close");
        assertFalse(adapter.canAcceptMore());
    }

    @Test
    void testSend_DeliveryToResponse() {
        Map<String, String> headers = new HashMap<>();
        headers.put("x-header", "value");
        byte[] payload = "test-message".getBytes();

        QueuedMessage qm = new QueuedMessage(
                100,
                payload,
                headers,
                "test.key",
                System.currentTimeMillis(),
                false,
                0
        );
        MessageDelivery delivery = MessageDelivery.of(42, qm);

        adapter.send(delivery);

        ArgumentCaptor<ConsumerFrame> captor = ArgumentCaptor.forClass(ConsumerFrame.class);
        verify(responseObserver, times(1)).onNext(captor.capture());

        ConsumerFrame frame = captor.getValue();
        assertThat(frame).isInstanceOf(ConsumerFrame.Delivery.class);
        ConsumerFrame.Delivery d = (ConsumerFrame.Delivery) frame;
        assertEquals(42, d.delivery().deliveryTag());
        assertEquals(100, d.delivery().message().getMessageId());
        assertEquals("test.key", d.delivery().message().getRoutingKey());
    }

    @Test
    void testSend_MultipleDeliveries() {
        QueuedMessage qm1 = new QueuedMessage(1, "msg1".getBytes(), null, "key1", 1000, false, 0);
        QueuedMessage qm2 = new QueuedMessage(2, "msg2".getBytes(), null, "key2", 2000, false, 0);

        MessageDelivery del1 = MessageDelivery.of(10, qm1);
        MessageDelivery del2 = MessageDelivery.of(11, qm2);

        adapter.send(del1);
        adapter.send(del2);

        ArgumentCaptor<ConsumerFrame> captor = ArgumentCaptor.forClass(ConsumerFrame.class);
        verify(responseObserver, times(2)).onNext(captor.capture());

        java.util.List<ConsumerFrame> responses = captor.getAllValues();
        assertEquals(2, responses.size());
        assertEquals(10, ((ConsumerFrame.Delivery) responses.get(0)).delivery().deliveryTag());
        assertEquals(11, ((ConsumerFrame.Delivery) responses.get(1)).delivery().deliveryTag());
    }

    @Test
    void testSend_IgnoredAfterClose() {
        adapter.close("closed");
        QueuedMessage qm = new QueuedMessage(1, new byte[0], null, "key", 1000, false, 0);
        MessageDelivery delivery = MessageDelivery.of(99, qm);

        adapter.send(delivery);

        verify(responseObserver, times(0)).onNext(any());
    }

    @Test
    void testClose_SendsCompletionSignal() {
        adapter.close("test-reason");

        verify(responseObserver, times(0)).onNext(any());
        verify(responseObserver, times(1)).onCompleted();
    }

    @Test
    void testClose_Idempotent() {
        adapter.close("first");
        adapter.close("second");

        verify(responseObserver, times(1)).onCompleted();
    }

    @Test
    void testOnAck_NoOp() {
        adapter.onAck(42);
        verify(responseObserver, times(0)).onNext(any());
    }

    @Test
    void testOnNack_NoOp() {
        adapter.onNack(42, true);
        verify(responseObserver, times(0)).onNext(any());
    }

    @Test
    void testSend_WithStreamException() {
        doThrow(new RuntimeException("Stream broken")).when(responseObserver).onNext(any());
        QueuedMessage qm = new QueuedMessage(1, new byte[0], null, "key", 1000, false, 0);
        MessageDelivery delivery = MessageDelivery.of(50, qm);

        adapter.send(delivery);

        assertFalse(adapter.canAcceptMore());
        verify(responseObserver, times(1)).onCompleted();
    }

    @Test
    void testDifferentAdapters_DifferentTags() {
        GrpcConsumerChannelAdapter adapter1 = new GrpcConsumerChannelAdapter(responseObserver);
        GrpcConsumerChannelAdapter adapter2 = new GrpcConsumerChannelAdapter(responseObserver);

        String tag1 = adapter1.consumerTag();
        String tag2 = adapter2.consumerTag();

        assertNotEquals(tag1, tag2);
    }
}
