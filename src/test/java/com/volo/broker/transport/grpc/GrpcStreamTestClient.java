package com.volo.broker.transport.grpc;

import com.custombroker.grpc.AckAction;
import com.custombroker.grpc.BrokerResponse;
import com.custombroker.grpc.ConsumerRequest;
import com.custombroker.grpc.ConsumerServiceGrpc;
import com.custombroker.grpc.ErrorCode;
import com.custombroker.grpc.MessageDelivery;
import com.custombroker.grpc.NackAction;
import com.custombroker.grpc.PublishAction;
import com.custombroker.grpc.PublisherRequest;
import com.custombroker.grpc.PublisherResponse;
import com.custombroker.grpc.PublisherServiceGrpc;
import com.custombroker.grpc.SubscribeAction;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Streaming publisher/consumer test client helpers for gRPC E2E tests.
 */
final class GrpcStreamTestClient {

    private GrpcStreamTestClient() {
    }

    static PublishOutcome publishBatch(
            PublisherServiceGrpc.PublisherServiceStub stub,
            String routingKey,
            int count,
            int payloadSizeBytes,
            long seedOffset
    ) {
        AtomicInteger ackCount = new AtomicInteger();
        AtomicInteger lastRoutedQueues = new AtomicInteger();
        List<ErrorCode> nacks = new CopyOnWriteArrayList<>();
        AtomicReference<Throwable> streamError = new AtomicReference<>();

        StreamObserver<PublisherRequest> req = stub.openPublisherChannel(new StreamObserver<>() {
            @Override
            public void onNext(PublisherResponse resp) {
                if (resp.hasAck()) {
                    lastRoutedQueues.set(resp.getAck().getRoutedQueueCount());
                    ackCount.incrementAndGet();
                } else if (resp.hasNack()) {
                    nacks.add(resp.getNack().getError().getCode());
                }
            }

            @Override
            public void onError(Throwable t) {
                streamError.compareAndSet(null, t);
            }

            @Override
            public void onCompleted() {
            }
        });

        for (int i = 0; i < count; i++) {
            long seed = seedOffset + i;
            byte[] bytes = GrpcBrokerTestHarness.generatePayload(seed, payloadSizeBytes);
            req.onNext(PublisherRequest.newBuilder()
                    .setPublish(PublishAction.newBuilder()
                            .setClientPublishId(i + 1L)
                            .setRoutingKey(routingKey)
                            .setPayload(ByteString.copyFrom(bytes))
                            .putHeaders("seed", Long.toString(seed))
                            .putHeaders("size", Integer.toString(payloadSizeBytes))
                            .build())
                    .build());
        }

        GrpcBrokerTestHarness.awaitCondition(
                () -> ackCount.get() + nacks.size() >= count || streamError.get() != null,
                Duration.ofSeconds(30),
                "publisher responses for " + routingKey
        );
        req.onCompleted();
        assertThat(streamError.get()).isNull();
        return new PublishOutcome(ackCount.get(), lastRoutedQueues.get(), List.copyOf(nacks));
    }

    static ConsumerSession subscribe(
            ConsumerServiceGrpc.ConsumerServiceStub stub,
            String queueName,
            int prefetch,
            DeliveryHandler handler
    ) {
        ConsumerSession session = new ConsumerSession(handler);
        StreamObserver<ConsumerRequest> req = stub.openChannel(session.responseObserver());
        session.attachRequestObserver(req);
        req.onNext(ConsumerRequest.newBuilder()
                .setSubscribe(SubscribeAction.newBuilder()
                        .setQueueName(queueName)
                        .setPrefetchCount(prefetch)
                        .build())
                .build());
        return session;
    }

    static void verifyPayloadCrc(MessageDelivery delivery) {
        long seed = Long.parseLong(delivery.getMessage().getHeadersMap().get("seed"));
        int expectedSize = Integer.parseInt(delivery.getMessage().getHeadersMap().get("size"));
        byte[] actual = delivery.getMessage().getPayload().toByteArray();
        assertThat(actual).hasSize(expectedSize);
        long expectedCrc = GrpcBrokerTestHarness.crc32c(GrpcBrokerTestHarness.generatePayload(seed, expectedSize));
        assertThat(GrpcBrokerTestHarness.crc32c(actual)).isEqualTo(expectedCrc);
    }

    @FunctionalInterface
    interface DeliveryHandler {
        void onDelivery(MessageDelivery delivery, ConsumerSession session);
    }

    record PublishOutcome(int ackCount, int lastRoutedQueueCount, List<ErrorCode> nacks) {
    }

    static final class ConsumerSession implements AutoCloseable {
        private final DeliveryHandler handler;
        private final AtomicInteger deliveryCount = new AtomicInteger();
        private final AtomicInteger ackedCount = new AtomicInteger();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private volatile StreamObserver<ConsumerRequest> requestObserver;

        ConsumerSession(DeliveryHandler handler) {
            this.handler = handler;
        }

        void attachRequestObserver(StreamObserver<ConsumerRequest> observer) {
            this.requestObserver = observer;
        }

        StreamObserver<BrokerResponse> responseObserver() {
            return new StreamObserver<>() {
                @Override
                public void onNext(BrokerResponse resp) {
                    if (resp.hasDelivery()) {
                        deliveryCount.incrementAndGet();
                        handler.onDelivery(resp.getDelivery(), ConsumerSession.this);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    error.compareAndSet(null, t);
                }

                @Override
                public void onCompleted() {
                }
            };
        }

        void ack(MessageDelivery delivery) {
            synchronized (this) {
                requestObserver.onNext(ConsumerRequest.newBuilder()
                        .setAck(AckAction.newBuilder()
                                .setDeliveryTag(delivery.getDeliveryTag())
                                .setMessageId(delivery.getMessage().getId())
                                .build())
                        .build());
            }
            ackedCount.incrementAndGet();
        }

        void nack(MessageDelivery delivery, boolean requeue) {
            synchronized (this) {
                requestObserver.onNext(ConsumerRequest.newBuilder()
                        .setNack(NackAction.newBuilder()
                                .setDeliveryTag(delivery.getDeliveryTag())
                                .setMessageId(delivery.getMessage().getId())
                                .setRequeue(requeue)
                                .build())
                        .build());
            }
        }

        int deliveryCount() {
            return deliveryCount.get();
        }

        int ackedCount() {
            return ackedCount.get();
        }

        Throwable error() {
            return error.get();
        }

        @Override
        public void close() {
            if (requestObserver != null) {
                synchronized (this) {
                    requestObserver.onCompleted();
                }
            }
        }
    }
}
