package com.volo.broker.transport.grpc.codec.outbound;

import com.custombroker.grpc.BrokerResponse;
import com.volo.broker.broker.message.MessageDelivery;

import java.util.Objects;

/**
 * Outbound transport frame representing a response to a consumer.
 */
public sealed interface ConsumerFrame permits ConsumerFrame.Delivery, ConsumerFrame.Proto {

    record Delivery(MessageDelivery delivery) implements ConsumerFrame {
        public Delivery {
            Objects.requireNonNull(delivery, "delivery must not be null");
        }
    }

    record Proto(BrokerResponse response) implements ConsumerFrame {
        public Proto {
            Objects.requireNonNull(response, "response must not be null");
        }
    }
}
