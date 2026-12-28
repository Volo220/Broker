package com.volo.broker.persistence.aol.codec;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Encodes, decodes, and validates UTF-8 routing keys and header maps for AOL data records.
 */
final class RecordHeaderEncoding {

    private static final int MAX_UINT16 = 0xFFFF;

    record EncodedHeaders(List<Entry> entries) {
        record Entry(byte[] keyBytes, byte[] valBytes) {}

        int totalBytes() {
            int total = 0;
            for (Entry e : entries) {
                total += Short.BYTES + e.keyBytes().length + Short.BYTES + e.valBytes().length;
            }
            return total;
        }
    }

    private RecordHeaderEncoding() {}

    static byte[] toUtf8(String value) {
        return (value == null ? "" : value).getBytes(StandardCharsets.UTF_8);
    }

    static EncodedHeaders encodeHeaders(Map<String, String> headers) {
        var entries = new ArrayList<EncodedHeaders.Entry>(headers.size());
        for (Map.Entry<String, String> h : headers.entrySet()) {
            entries.add(new EncodedHeaders.Entry(toUtf8(h.getKey()), toUtf8(h.getValue())));
        }
        return new EncodedHeaders(entries);
    }

    static int computeHeadersBytes(Map<String, String> headers) {
        int total = 0;
        for (Map.Entry<String, String> e : headers.entrySet()) {
            total += Integer.BYTES + toUtf8(e.getKey()).length + toUtf8(e.getValue()).length;
        }
        return total;
    }

    static void validateLengths(byte[] routingKey, Map<String, String> headers, EncodedHeaders encoded) {
        if (routingKey.length > MAX_UINT16) {
            throw new CodecException("Routing key exceeds %d bytes".formatted(MAX_UINT16));
        }
        if (headers.size() > MAX_UINT16) {
            throw new CodecException("Headers count exceeds %d".formatted(MAX_UINT16));
        }
        for (EncodedHeaders.Entry e : encoded.entries()) {
            if (e.keyBytes().length > MAX_UINT16 || e.valBytes().length > MAX_UINT16) {
                throw new CodecException("Header key/value exceeds %d bytes".formatted(MAX_UINT16));
            }
        }
    }

    static Map<String, String> readHeaders(ByteBuffer buf, int count) {
        Map<String, String> headers = new HashMap<>(count * 2);
        for (int i = 0; i < count; i++) {
            headers.put(readUtf8(buf, "header key"), readUtf8(buf, "header value"));
        }
        return headers;
    }

    static String readUtf8(ByteBuffer buf, String fieldName) {
        return new String(readBytes(buf, Short.toUnsignedInt(buf.getShort()), fieldName), StandardCharsets.UTF_8);
    }

    static byte[] readBytes(ByteBuffer buf, int length, String fieldName) {
        if (length < 0 || length > buf.remaining()) {
            throw new CodecException("Invalid length %d for field '%s'; remaining bytes: %d"
                    .formatted(length, fieldName, buf.remaining()));
        }
        byte[] bytes = new byte[length];
        buf.get(bytes);
        return bytes;
    }
}
