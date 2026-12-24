package com.volo.broker.persistence.aol.codec;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.HeapPayloadAllocator;
import com.volo.broker.buffer.Payload;
import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.persistence.aol.io.AolFile;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Encodes and decodes {@link QueuedMessage} instances in the AOL binary record format.
 * Supports zero-heap-copy gathering writes and streaming off-heap decoding via {@link PayloadAllocator}.
 */
public final class DataRecordCodec {

    public static final byte CURRENT_VERSION = 1;
    public static final int FIXED_BODY_SIZE = 39;

    private static final byte FLAGS_NONE = 0;
    private static final int RECORD_LENGTH_FIELD_SIZE = Integer.BYTES;
    private static final int CRC_SIZE = Integer.BYTES;
    private static final int MAX_UINT16 = 0xFFFF;
    private static final int ROUTING_KEY_LEN_OFFSET = 31;
    private static final int PAYLOAD_LEN_OFFSET = 35;
    private static final ByteBuffer EMPTY_BUFFER = ByteBuffer.allocate(0).asReadOnlyBuffer();

    private final PayloadAllocator payloadAllocator;

    public DataRecordCodec() {
        this(new HeapPayloadAllocator());
    }

    public DataRecordCodec(PayloadAllocator payloadAllocator) {
        this.payloadAllocator = Objects.requireNonNull(payloadAllocator, "payloadAllocator must not be null");
    }

    public ByteBuffer encode(QueuedMessage message, long queueOffset) {
        ByteBuffer[] slices = encodeSlices(message, queueOffset);
        int total = 0;
        for (ByteBuffer slice : slices) total += slice.remaining();
        ByteBuffer combined = ByteBuffer.allocate(total);
        for (ByteBuffer slice : slices) combined.put(slice);
        combined.flip();
        return combined.asReadOnlyBuffer();
    }

    public ByteBuffer[] encodeSlices(QueuedMessage message, long queueOffset) {
        Objects.requireNonNull(message, "message must not be null");
        byte[] routingKeyBytes = toUtf8(message.getRoutingKey());
        EncodedHeaders encodedHeaders = encodeHeaders(message.getHeaders());
        Payload payload = message.getPayload();
        validateLengths(routingKeyBytes, message.getHeaders(), encodedHeaders);

        int headerBodySize = FIXED_BODY_SIZE + routingKeyBytes.length + encodedHeaders.totalBytes();
        int bodySize = headerBodySize + payload.size() + CRC_SIZE;

        ByteBuffer headerBuf = encodeHeader(bodySize, headerBodySize, queueOffset, message, routingKeyBytes, encodedHeaders);
        ByteBuffer crcHeaderSlice = headerBuf.slice(RECORD_LENGTH_FIELD_SIZE, headerBodySize);
        ByteBuffer crcBuf = ByteBuffer.allocate(CRC_SIZE);

        if (payload.isEmpty()) {
            crcBuf.putInt(Crc32cUtil.compute(crcHeaderSlice)).flip();
            return new ByteBuffer[]{headerBuf, crcBuf};
        }

        ByteBuffer payloadBuf = payload.asReadOnlyByteBuffer();
        crcBuf.putInt(Crc32cUtil.compute(crcHeaderSlice, payloadBuf)).flip();
        return new ByteBuffer[]{headerBuf, payloadBuf, crcBuf};
    }

    public DecodedRecord decode(ByteBuffer buf) {
        int recordStart = buf.position();
        int recordLength = buf.getInt();
        validateRecordLength(recordLength, recordStart);

        int crcStart = buf.position();
        RecordMeta meta = readMeta(buf);
        validateVersion(meta.version());
        Payload payload = Payload.wrap(readBytes(buf, meta.payloadLength(), "payload"));
        int crcEnd = buf.position();
        int storedCrc = buf.getInt();

        verifyCrc(meta.queueOffset(), storedCrc, Crc32cUtil.compute(buf.slice(crcStart, crcEnd - crcStart)), payload);
        return new DecodedRecord(meta.queueOffset(), buildMessage(meta, payload));
    }

    public DecodedRecord decode(AolFile file, long position, int recordLength) throws IOException {
        validateRecordLength(recordLength, position);
        long bodyPos = position + RECORD_LENGTH_FIELD_SIZE;
        long crcPos = bodyPos + recordLength - CRC_SIZE;

        ByteBuffer fixedBuf = file.read(bodyPos, FIXED_BODY_SIZE);
        ByteBuffer fixedForCrc = fixedBuf.duplicate();
        int routingKeyLen = Short.toUnsignedInt(fixedBuf.getShort(ROUTING_KEY_LEN_OFFSET));
        int payloadLength = fixedBuf.getInt(PAYLOAD_LEN_OFFSET);

        int variableMetaBytes = recordLength - CRC_SIZE - payloadLength - FIXED_BODY_SIZE;
        if (payloadLength < 0 || variableMetaBytes < routingKeyLen) {
            throw new CodecException("Corrupt metadata size %d at position %d".formatted(variableMetaBytes, position));
        }

        ByteBuffer varMetaBuf = variableMetaBytes == 0
                ? EMPTY_BUFFER
                : file.read(bodyPos + FIXED_BODY_SIZE, variableMetaBytes);
        ByteBuffer varMetaForCrc = varMetaBuf.duplicate();

        RecordMeta meta = readMeta(fixedBuf, varMetaBuf);
        validateVersion(meta.version());
        long payloadPos = bodyPos + FIXED_BODY_SIZE + variableMetaBytes;
        Payload payload = meta.payloadLength() == 0
                ? Payload.empty()
                : payloadAllocator.allocate(meta.payloadLength(), dst -> file.read(payloadPos, dst));

        int storedCrc;
        try {
            storedCrc = file.read(crcPos, CRC_SIZE).getInt();
        } catch (IOException | RuntimeException e) {
            payload.release();
            throw e;
        }

        int computedCrc = payload.isEmpty()
                ? Crc32cUtil.compute(fixedForCrc, varMetaForCrc)
                : Crc32cUtil.compute(fixedForCrc, varMetaForCrc, payload.asReadOnlyByteBuffer());
        verifyCrc(meta.queueOffset(), storedCrc, computedCrc, payload);
        return new DecodedRecord(meta.queueOffset(), buildMessage(meta, payload));
    }

    public int computeEncodedSize(QueuedMessage message) {
        int headersBytes = message.getHeaders().entrySet().stream()
                .mapToInt(e -> Integer.BYTES + toUtf8(e.getKey()).length + toUtf8(e.getValue()).length)
                .sum();
        return RECORD_LENGTH_FIELD_SIZE + FIXED_BODY_SIZE
                + toUtf8(message.getRoutingKey()).length
                + headersBytes + message.getPayload().size() + CRC_SIZE;
    }

    private ByteBuffer encodeHeader(int bodySize, int headerBodySize, long queueOffset,
                                    QueuedMessage msg, byte[] rkBytes, EncodedHeaders headers) {
        ByteBuffer buf = ByteBuffer.allocate(RECORD_LENGTH_FIELD_SIZE + headerBodySize);
        buf.putInt(bodySize);
        buf.put(CURRENT_VERSION).put(FLAGS_NONE);
        buf.putLong(queueOffset).putLong(msg.getMessageId()).putLong(msg.getCreatedAt());
        buf.put(msg.isRedelivered() ? (byte) 1 : (byte) 0).putInt(msg.getDeliveryAttempt());
        buf.putShort((short) rkBytes.length).putShort((short) msg.getHeaders().size()).putInt(msg.getPayload().size());
        buf.put(rkBytes);
        for (EncodedHeaders.Entry e : headers.entries()) {
            buf.putShort((short) e.keyBytes().length).put(e.keyBytes());
            buf.putShort((short) e.valBytes().length).put(e.valBytes());
        }
        buf.flip();
        return buf;
    }

    private RecordMeta readMeta(ByteBuffer buf) {
        return readMeta(buf, buf);
    }

    private RecordMeta readMeta(ByteBuffer fixedBuf, ByteBuffer varMetaBuf) {
        byte version = fixedBuf.get();
        fixedBuf.get(); // flags
        long queueOffset = fixedBuf.getLong();
        long messageId = fixedBuf.getLong();
        long createdAt = fixedBuf.getLong();
        boolean redelivered = fixedBuf.get() == 1;
        int deliveryAttempts = fixedBuf.getInt();
        int routingKeyLength = Short.toUnsignedInt(fixedBuf.getShort());
        int headersCount = Short.toUnsignedInt(fixedBuf.getShort());
        int payloadLength = fixedBuf.getInt();

        String routingKey = new String(readBytes(varMetaBuf, routingKeyLength, "routingKey"), StandardCharsets.UTF_8);
        Map<String, String> headers = new HashMap<>(headersCount * 2);
        for (int i = 0; i < headersCount; i++) {
            headers.put(readUtf8(varMetaBuf, "header key"), readUtf8(varMetaBuf, "header value"));
        }
        return new RecordMeta(version, queueOffset, messageId, createdAt, redelivered,
                deliveryAttempts, routingKey, headers, payloadLength);
    }

    private static void validateVersion(byte version) {
        if (version != CURRENT_VERSION) {
            throw new CodecException.UnsupportedVersionException(version);
        }
    }

    private static void verifyCrc(long queueOffset, int storedCrc, int computedCrc, Payload payload) {
        if (storedCrc != computedCrc) {
            payload.release();
            throw new CodecException.ChecksumMismatchException(queueOffset, storedCrc, computedCrc);
        }
    }

    private static QueuedMessage buildMessage(RecordMeta m, Payload payload) {
        return new QueuedMessage(m.messageId(), payload, m.headers(), m.routingKey(),
                m.createdAt(), m.redelivered(), m.deliveryAttempts(), m.queueOffset());
    }

    private static byte[] toUtf8(String s) {
        return (s == null ? "" : s).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] readBytes(ByteBuffer buf, int length, String fieldName) {
        if (length < 0 || length > buf.remaining()) {
            throw new CodecException("Invalid length %d for field '%s'; remaining bytes: %d"
                    .formatted(length, fieldName, buf.remaining()));
        }
        byte[] bytes = new byte[length];
        buf.get(bytes);
        return bytes;
    }

    private static String readUtf8(ByteBuffer buf, String fieldName) {
        return new String(readBytes(buf, Short.toUnsignedInt(buf.getShort()), fieldName), StandardCharsets.UTF_8);
    }

    private static void validateRecordLength(int recordLength, long pos) {
        int minimumBody = FIXED_BODY_SIZE + CRC_SIZE;
        if (recordLength < minimumBody) {
            throw new CodecException("recordLength=%d at byte position %d is smaller than minimum %d"
                    .formatted(recordLength, pos, minimumBody));
        }
    }

    private static void validateLengths(byte[] rk, Map<String, String> headers, EncodedHeaders enc) {
        if (rk.length > MAX_UINT16) throw new CodecException("Routing key exceeds %d bytes".formatted(MAX_UINT16));
        if (headers.size() > MAX_UINT16) throw new CodecException("Headers count exceeds %d".formatted(MAX_UINT16));
        for (EncodedHeaders.Entry e : enc.entries()) {
            if (e.keyBytes().length > MAX_UINT16 || e.valBytes().length > MAX_UINT16) {
                throw new CodecException("Header key/value exceeds %d bytes".formatted(MAX_UINT16));
            }
        }
    }

    private record RecordMeta(byte version, long queueOffset, long messageId, long createdAt, boolean redelivered,
                              int deliveryAttempts, String routingKey, Map<String, String> headers, int payloadLength) {}

    private record EncodedHeaders(List<Entry> entries) {
        record Entry(byte[] keyBytes, byte[] valBytes) {}
        int totalBytes() {
            return entries.stream().mapToInt(e -> 2 + e.keyBytes().length + 2 + e.valBytes().length).sum();
        }
    }

    private static EncodedHeaders encodeHeaders(Map<String, String> headers) {
        var entries = new ArrayList<EncodedHeaders.Entry>(headers.size());
        for (Map.Entry<String, String> h : headers.entrySet()) {
            entries.add(new EncodedHeaders.Entry(toUtf8(h.getKey()), toUtf8(h.getValue())));
        }
        return new EncodedHeaders(entries);
    }
}
