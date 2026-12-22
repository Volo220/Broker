package com.volo.broker.transport.grpc;

import com.custombroker.grpc.ConsumerServiceGrpc;
import com.custombroker.grpc.ErrorCode;
import com.custombroker.grpc.QueueSettings;
import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.transport.grpc.GrpcStreamTestClient.ConsumerSession;
import com.volo.broker.transport.grpc.GrpcStreamTestClient.PublishOutcome;
import io.grpc.ManagedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.LocalGrpcPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared E2E test suite verifying zero-leak payload lifecycle and CRC32C data integrity
 * over a real Netty gRPC socket across both POOLED_DIRECT and HEAP modes.
 */
abstract class AbstractBrokerEndToEndTest {

    @TempDir
    static Path aolTempDir;

    @DynamicPropertySource
    static void registerTempAolDir(DynamicPropertyRegistry registry) {
        registry.add("broker.aol.base-dir", () -> aolTempDir.toAbsolutePath().toString());
    }

    @LocalGrpcPort
    private int grpcPort;

    @Autowired
    protected PayloadAllocator payloadAllocator;

    private GrpcBrokerTestHarness harness;
    private final List<String> createdQueues = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUpHarness() {
        harness = new GrpcBrokerTestHarness(grpcPort);
    }

    @AfterEach
    void tearDownHarness() {
        for (String queue : createdQueues) {
            try {
                harness.deleteQueue(queue);
            } catch (AssertionError ignored) {
                // Queue may already be deleted by the test itself
            }
        }
        createdQueues.clear();
        if (harness != null) {
            harness.close();
        }
        assertAllBuffersReleased();
    }

    @Test
    void fanOut10kMessagesAcross3Queues_shouldPreserveCrc32cAndReleaseAllBuffers() {
        String prefix = "fanout." + uniqueSuffix();
        String q1 = declare(prefix + ".eu", GrpcBrokerTestHarness.reliableMemoryQueue(true));
        String q2 = declare(prefix + ".us", GrpcBrokerTestHarness.reliableMemoryQueue(true));
        String q3 = declare(prefix + ".apac", GrpcBrokerTestHarness.reliableMemoryQueue(true));

        try (ConsumerSession c1 = subscribeAcking(q1, 256);
             ConsumerSession c2 = subscribeAcking(q2, 256);
             ConsumerSession c3 = subscribeAcking(q3, 256)) {

            PublishOutcome outcome = GrpcStreamTestClient.publishBatch(
                    harness.publisherStub(), prefix + ".*", 10_000, 2048, 1_000L);
            assertThat(outcome.ackCount()).isEqualTo(10_000);
            assertThat(outcome.lastRoutedQueueCount()).isEqualTo(3);
            assertThat(outcome.nacks()).isEmpty();

            awaitAcked(c1, 10_000);
            awaitAcked(c2, 10_000);
            awaitAcked(c3, 10_000);
        }
        assertAllBuffersReleased();
    }

    @Test
    void nackWithRequeueAndWithoutRequeue_shouldPreserveDataAndReleaseAllBuffers() {
        String queue = declare("nack." + uniqueSuffix(), GrpcBrokerTestHarness.reliableMemoryQueue(true));
        AtomicInteger redeliveredAcked = new AtomicInteger();

        try (ConsumerSession consumer = GrpcStreamTestClient.subscribe(
                harness.consumerStub(), queue, 64, (delivery, session) -> {
                    GrpcStreamTestClient.verifyPayloadCrc(delivery);
                    if (!delivery.getRedelivered()) {
                        long seed = Long.parseLong(delivery.getMessage().getHeadersMap().get("seed"));
                        session.nack(delivery, seed % 2 == 0);
                    } else {
                        assertThat(delivery.getDeliveryAttempt()).isEqualTo(1);
                        session.ack(delivery);
                        redeliveredAcked.incrementAndGet();
                    }
                })) {

            PublishOutcome outcome = GrpcStreamTestClient.publishBatch(
                    harness.publisherStub(), queue, 200, 2048, 0L);
            assertThat(outcome.ackCount()).isEqualTo(200);

            GrpcBrokerTestHarness.awaitCondition(
                    () -> redeliveredAcked.get() == 100,
                    Duration.ofSeconds(15),
                    "100 redelivered messages ACKed"
            );
            assertThat(consumer.error()).isNull();
        }
        assertAllBuffersReleased();
    }

    @Test
    void abruptConsumerDisconnect_shouldRequeueOrDiscardWithoutBufferLeak() {
        String qRequeue = declare("disc.req." + uniqueSuffix(), GrpcBrokerTestHarness.reliableMemoryQueue(true));
        String qDiscard = declare("disc.disc." + uniqueSuffix(), GrpcBrokerTestHarness.reliableMemoryQueue(false));
        GrpcStreamTestClient.publishBatch(harness.publisherStub(), qRequeue, 200, 2048, 10_000L);
        GrpcStreamTestClient.publishBatch(harness.publisherStub(), qDiscard, 200, 2048, 20_000L);

        int droppedCount = disconnectAfterPrefetch(qRequeue, qDiscard, 50);

        try (ConsumerSession cRequeue = subscribeAcking(qRequeue, 64);
             ConsumerSession cDiscard = subscribeAcking(qDiscard, 64)) {
            awaitAcked(cRequeue, 200);
            awaitAcked(cDiscard, 200 - droppedCount);
        }
        assertAllBuffersReleased();
    }

    @Test
    void deleteQueueWithBacklogAndInFlight_shouldDrainAndReleaseAllBuffers() {
        String queue = declare("del." + uniqueSuffix(), GrpcBrokerTestHarness.reliableMemoryQueue(true));
        GrpcStreamTestClient.publishBatch(harness.publisherStub(), queue, 300, 2048, 30_000L);

        List<com.custombroker.grpc.MessageDelivery> inFlight = new CopyOnWriteArrayList<>();
        try (ConsumerSession consumer = GrpcStreamTestClient.subscribe(
                harness.consumerStub(), queue, 50, (d, s) -> inFlight.add(d))) {
            GrpcBrokerTestHarness.awaitCondition(
                    () -> inFlight.size() == 50, Duration.ofSeconds(10), "50 in-flight deliveries");
            harness.deleteQueue(queue);
            createdQueues.remove(queue);
            for (int i = 0; i < 10; i++) {
                consumer.ack(inFlight.get(i));
            }
        }
        assertAllBuffersReleased();
    }

    @Test
    void mixedPayloadSizesAndRejectedPublishes_shouldReleaseAllBuffers() {
        String queue = declare("mixed." + uniqueSuffix(), GrpcBrokerTestHarness.reliableMemoryQueue(true));
        int[] sizes = {128, 2048, 98_304};

        try (ConsumerSession consumer = subscribeAcking(queue, 16)) {
            for (int i = 0; i < sizes.length; i++) {
                PublishOutcome ok = GrpcStreamTestClient.publishBatch(
                        harness.publisherStub(), queue, 1, sizes[i], 40_000L + i);
                assertThat(ok.ackCount()).isEqualTo(1);
            }
            PublishOutcome empty = GrpcStreamTestClient.publishBatch(
                    harness.publisherStub(), queue, 1, 0, 45_000L);
            assertThat(empty.nacks()).containsExactly(ErrorCode.INVALID_REQUEST);

            PublishOutcome rejected = GrpcStreamTestClient.publishBatch(
                    harness.publisherStub(), "unmatched." + uniqueSuffix(), 1, 2048, 50_000L);
            assertThat(rejected.nacks()).containsExactly(ErrorCode.QUEUE_NOT_FOUND);
            awaitAcked(consumer, sizes.length);
        }
        assertAllBuffersReleased();
    }

    private int disconnectAfterPrefetch(String qRequeue, String qDiscard, int prefetch) {
        ManagedChannel ch1 = GrpcBrokerTestHarness.newChannel(harness.port());
        ManagedChannel ch2 = GrpcBrokerTestHarness.newChannel(harness.port());
        AtomicInteger reqCount = new AtomicInteger();
        AtomicInteger discCount = new AtomicInteger();
        GrpcStreamTestClient.subscribe(ConsumerServiceGrpc.newStub(ch1), qRequeue, prefetch,
                (d, s) -> reqCount.incrementAndGet());
        GrpcStreamTestClient.subscribe(ConsumerServiceGrpc.newStub(ch2), qDiscard, prefetch,
                (d, s) -> discCount.incrementAndGet());
        GrpcBrokerTestHarness.awaitCondition(
                () -> reqCount.get() >= prefetch && discCount.get() >= prefetch,
                Duration.ofSeconds(10), "in-flight prefetch before disconnect");
        ch1.shutdownNow();
        ch2.shutdownNow();
        return discCount.get();
    }

    private String declare(String queuePath, QueueSettings settings) {
        harness.declareQueue(queuePath, settings);
        createdQueues.add(queuePath);
        return queuePath;
    }

    private ConsumerSession subscribeAcking(String queue, int prefetch) {
        return GrpcStreamTestClient.subscribe(harness.consumerStub(), queue, prefetch, (delivery, session) -> {
            GrpcStreamTestClient.verifyPayloadCrc(delivery);
            session.ack(delivery);
        });
    }

    private static void awaitAcked(ConsumerSession session, int expected) {
        GrpcBrokerTestHarness.awaitCondition(
                () -> session.ackedCount() >= expected,
                Duration.ofSeconds(30),
                expected + " ACKed deliveries");
        assertThat(session.error()).isNull();
    }

    protected void assertAllBuffersReleased() {
        GrpcBrokerTestHarness.awaitCondition(
                () -> payloadAllocator.liveBuffers() == 0 && payloadAllocator.usedDirectBytes() == 0,
                Duration.ofSeconds(5),
                "all payload buffers released");
        assertThat(payloadAllocator.liveBuffers()).isZero();
        assertThat(payloadAllocator.usedDirectBytes()).isZero();
    }

    private static String uniqueSuffix() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
