package com.volo.broker.broker.message;

import java.util.Objects;

public record MessageDelivery(long deliveryTag, QueuedMessage message) {
    public MessageDelivery {
        Objects.requireNonNull(message, "message must not be null");
    }

    public static MessageDelivery of(long deliveryTag, QueuedMessage message) {
        return new MessageDelivery(deliveryTag, message);
    }
}
