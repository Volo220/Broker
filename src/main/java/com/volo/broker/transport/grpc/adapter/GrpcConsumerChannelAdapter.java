package com.volo.broker.transport.grpc.adapter;

import com.volo.broker.broker.message.MessageDelivery;
import com.volo.broker.broker.subscription.ConsumerChannel;
import com.volo.broker.transport.grpc.SafeGrpcObserver;
import com.volo.broker.transport.grpc.codec.outbound.ConsumerFrame;
import com.volo.broker.transport.grpc.connection.ConsumerConnection;

import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GrpcConsumerChannelAdapter implements ConsumerChannel {
    private static final Logger log = LoggerFactory.getLogger(GrpcConsumerChannelAdapter.class);

    private final ConsumerConnection connection;

    public GrpcConsumerChannelAdapter(ConsumerConnection connection) {
        this.connection = connection;
    }

    public GrpcConsumerChannelAdapter(StreamObserver<ConsumerFrame> responseObserver) {
        this(new ConsumerConnection(new SafeGrpcObserver<>(responseObserver), null));
    }

    @Override
    public String consumerTag() {
        return connection.consumerTag();
    }

    @Override
    public boolean canAcceptMore() {
        return !connection.isClosed();
    }

    @Override
    public void send(MessageDelivery delivery) {
        try {
            connection.send(new ConsumerFrame.Delivery(delivery));
        } catch (Exception e) {
            log.warn("Failed to deliver message (consumerTag={}, deliveryTag={}, payloadBytes={}): closing connection",
                    connection.consumerTag(),
                    delivery.deliveryTag(),
                    delivery.message().getPayload().size(),
                    e);
            connection.close();
        }
    }

    @Override
    public void close(String reason) {
        connection.close();
    }

    @Override
    public void onAck(long deliveryTag) {
    }

    @Override
    public void onNack(long deliveryTag, boolean requeue) {
    }
}
