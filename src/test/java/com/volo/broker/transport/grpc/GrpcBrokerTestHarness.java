package com.volo.broker.transport.grpc;

import com.custombroker.grpc.ConsumerAckMode;
import com.custombroker.grpc.ConsumerServiceGrpc;
import com.custombroker.grpc.DeclareQueueRequest;
import com.custombroker.grpc.DeleteQueueRequest;
import com.custombroker.grpc.DispatchPolicy;
import com.custombroker.grpc.PersistenceMode;
import com.custombroker.grpc.PublishAckMode;
import com.custombroker.grpc.PublisherServiceGrpc;
import com.custombroker.grpc.QueueLifecyclePolicy;
import com.custombroker.grpc.QueueOperationResponse;
import com.custombroker.grpc.QueueServiceGrpc;
import com.custombroker.grpc.QueueSettings;
import com.custombroker.grpc.RedeliveryPolicy;
import io.grpc.ManagedChannel;
import io.grpc.netty.NettyChannelBuilder;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.zip.CRC32C;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reusable gRPC client harness and payload verification helpers for E2E broker tests.
 */
final class GrpcBrokerTestHarness implements AutoCloseable {

    private static final int MAX_MESSAGE_BYTES = 16 * 1024 * 1024;

    private final int port;
    private final ManagedChannel channel;
    private final QueueServiceGrpc.QueueServiceBlockingStub queueStub;
    private final PublisherServiceGrpc.PublisherServiceStub publisherStub;
    private final ConsumerServiceGrpc.ConsumerServiceStub consumerStub;

    GrpcBrokerTestHarness(int port) {
        this.port = port;
        this.channel = newChannel(port);
        this.queueStub = QueueServiceGrpc.newBlockingStub(channel);
        this.publisherStub = PublisherServiceGrpc.newStub(channel);
        this.consumerStub = ConsumerServiceGrpc.newStub(channel);
    }

    static ManagedChannel newChannel(int port) {
        return NettyChannelBuilder.forAddress("localhost", port)
                .usePlaintext()
                .maxInboundMessageSize(MAX_MESSAGE_BYTES)
                .build();
    }

    int port() {
        return port;
    }

    PublisherServiceGrpc.PublisherServiceStub publisherStub() {
        return publisherStub;
    }

    ConsumerServiceGrpc.ConsumerServiceStub consumerStub() {
        return consumerStub;
    }

    void declareQueue(String queuePath, QueueSettings settings) {
        QueueOperationResponse response = queueStub.declareQueue(
                DeclareQueueRequest.newBuilder()
                        .setQueuePath(queuePath)
                        .setSettings(settings)
                        .build()
        );
        assertThat(response.getSuccess())
                .as("Declare queue %s failed: %s", queuePath, response.getError().getMessage())
                .isTrue();
    }

    void deleteQueue(String queuePath) {
        QueueOperationResponse response = queueStub.deleteQueue(
                DeleteQueueRequest.newBuilder().setQueuePath(queuePath).build()
        );
        assertThat(response.getSuccess())
                .as("Delete queue %s failed: %s", queuePath, response.getError().getMessage())
                .isTrue();
    }

    static QueueSettings reliableMemoryQueue(boolean requeueOnDisconnect) {
        return QueueSettings.newBuilder()
                .setPersistenceMode(PersistenceMode.MEMORY_ONLY)
                .setPublishAckMode(PublishAckMode.PUBLISH_ACK_ENABLED)
                .setConsumerAckMode(ConsumerAckMode.CONSUMER_ACK_ENABLED)
                .setRedeliveryPolicy(RedeliveryPolicy.newBuilder()
                        .setEnabled(true)
                        .setMaxAttempts(3)
                        .setRequeueOnDisconnect(requeueOnDisconnect)
                        .setRequeueOnSendFailure(true)
                        .build())
                .setLifecyclePolicy(QueueLifecyclePolicy.newBuilder()
                        .setDurable(false)
                        .build())
                .setDispatchPolicy(DispatchPolicy.newBuilder()
                        .setPrefetchCount(256)
                        .build())
                .build();
    }

    static byte[] generatePayload(long seed, int sizeBytes) {
        byte[] data = new byte[sizeBytes];
        long state = seed * 6364136223846793005L + 1442695040888963407L;
        for (int i = 0; i < sizeBytes; i++) {
            state = state * 6364136223846793005L + 1442695040888963407L;
            data[i] = (byte) (state >>> 56);
        }
        return data;
    }

    static long crc32c(byte[] data) {
        CRC32C crc = new CRC32C();
        crc.update(data, 0, data.length);
        return crc.getValue();
    }

    static void awaitCondition(BooleanSupplier condition, Duration timeout, String description) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for: " + description, e);
            }
        }
        assertThat(condition.getAsBoolean())
                .as("Timed out after %s waiting for: %s", timeout, description)
                .isTrue();
    }

    @Override
    public void close() {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            channel.shutdownNow();
        }
    }
}
