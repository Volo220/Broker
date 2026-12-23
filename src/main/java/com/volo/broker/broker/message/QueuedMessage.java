package com.volo.broker.broker.message;

import com.volo.broker.buffer.Payload;

import java.util.Map;

import lombok.Getter;

@Getter
public final class QueuedMessage {

    public static final long UNASSIGNED_QUEUE_OFFSET = -1L;

    private final long messageId;
    private final Payload payload;
    private final Map<String, String> headers;
    private final String routingKey;
    private final long createdAt;
    private final boolean redelivered;
    private final int deliveryAttempt;
    private final long queueOffset;
    private final int sizeBytes;

    public QueuedMessage(
            long messageId,
            Payload payload,
            Map<String, String> headers,
            String routingKey,
            long createdAt,
            boolean redelivered,
            int deliveryAttempt
    ) {
        this(messageId, payload, headers, routingKey, createdAt, redelivered, deliveryAttempt, UNASSIGNED_QUEUE_OFFSET);
    }

    public QueuedMessage(
            long messageId,
            Payload payload,
            Map<String, String> headers,
            String routingKey,
            long createdAt,
            boolean redelivered,
            int deliveryAttempt,
            long queueOffset
    ) {
        this.messageId = messageId;
        this.payload = payload == null ? Payload.empty() : payload;
        this.headers = normalizeHeaders(headers);
        this.routingKey = routingKey;
        this.createdAt = createdAt;
        this.redelivered = redelivered;
        this.deliveryAttempt = Math.max(0, deliveryAttempt);
        this.queueOffset = queueOffset < 0 ? UNASSIGNED_QUEUE_OFFSET : queueOffset;
        this.sizeBytes = computeSizeBytes(this.payload, this.headers);
    }

    public QueuedMessage(
            long messageId,
            byte[] payload,
            Map<String, String> headers,
            String routingKey,
            long createdAt,
            boolean redelivered,
            int deliveryAttempt
    ) {
        this(messageId, payload, headers, routingKey, createdAt, redelivered, deliveryAttempt, UNASSIGNED_QUEUE_OFFSET);
    }

    public QueuedMessage(
            long messageId,
            byte[] payload,
            Map<String, String> headers,
            String routingKey,
            long createdAt,
            boolean redelivered,
            int deliveryAttempt,
            long queueOffset
    ) {
        this(
                messageId,
                payload == null || payload.length == 0 ? Payload.empty() : Payload.of(payload),
                headers,
                routingKey,
                createdAt,
                redelivered,
                deliveryAttempt,
                queueOffset
        );
    }

    public boolean hasQueueOffset() {
        return queueOffset >= 0;
    }

    public QueuedMessage withQueueOffset(long queueOffset) {
        if (queueOffset < 0) {
            throw new IllegalArgumentException("queueOffset must be >= 0, got: " + queueOffset);
        }
        return new QueuedMessage(
                messageId,
                payload,
                headers,
                routingKey,
                createdAt,
                redelivered,
                deliveryAttempt,
                queueOffset
        );
    }

    public QueuedMessage asRedelivered() {
        return new QueuedMessage(
                messageId,
                payload,
                headers,
                routingKey,
                createdAt,
                true,
                deliveryAttempt + 1,
                queueOffset
        );
    }

    public int sizeBytes() {
        return sizeBytes;
    }

    public QueuedMessage retain() {
        if (payload != null) {
            payload.retain();
        }
        return this;
    }

    public boolean release() {
        return payload != null && payload.release();
    }

    private static int computeSizeBytes(Payload payload, Map<String, String> headers) {
        int headersBytes = 0;
        if (!headers.isEmpty()) {
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                headersBytes += entry.getKey().length() + entry.getValue().length();
            }
        }
        return payload.size() + headersBytes;
    }

    private static Map<String, String> normalizeHeaders(Map<String, String> headers) {
        if (headers == null || headers.isEmpty()) {
            return Map.of();
        }
        return Map.copyOf(headers);
    }
}
