package com.volo.broker.persistence.aol.segment;

import com.volo.broker.persistence.aol.codec.CodecException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("SegmentHeader")
class SegmentHeaderTest {

    @Test
    @DisplayName("encode -> decode round-trip preserves all fields and header size is 32 bytes")
    void round_trip_preserves_fields() {
        SegmentHeader original = new SegmentHeader(SegmentHeader.CURRENT_VERSION, (short) 0, 218_451L, 1_700_000_000_123L);
        ByteBuffer encoded = original.encode();

        assertThat(encoded.remaining()).isEqualTo(SegmentHeader.SIZE);
        assertThat(SegmentHeader.SIZE).isEqualTo(32);

        SegmentHeader decoded = SegmentHeader.decode(encoded);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    @DisplayName("decode rejects invalid magic bytes")
    void rejects_invalid_magic() {
        ByteBuffer buf = new SegmentHeader(SegmentHeader.CURRENT_VERSION, (short) 0, 0L, 1_000L).encode();
        byte[] bytes = new byte[SegmentHeader.SIZE];
        buf.get(bytes);
        bytes[0] = 'X';

        assertThatThrownBy(() -> SegmentHeader.decode(ByteBuffer.wrap(bytes)))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("magic");
    }

    @Test
    @DisplayName("decode rejects unsupported version")
    void rejects_unsupported_version() {
        ByteBuffer buf = new SegmentHeader((short) 99, (short) 0, 0L, 1_000L).encode();

        assertThatThrownBy(() -> SegmentHeader.decode(buf))
                .isInstanceOf(CodecException.UnsupportedVersionException.class);
    }

    @Test
    @DisplayName("decode rejects corrupted CRC32C")
    void rejects_corrupted_crc() {
        ByteBuffer buf = new SegmentHeader(SegmentHeader.CURRENT_VERSION, (short) 0, 42L, 1_000L).encode();
        byte[] bytes = new byte[SegmentHeader.SIZE];
        buf.get(bytes);
        bytes[10] ^= 0x01; // flip bit inside baseOffset

        assertThatThrownBy(() -> SegmentHeader.decode(ByteBuffer.wrap(bytes)))
                .isInstanceOf(CodecException.ChecksumMismatchException.class);
    }

    @Test
    @DisplayName("decode rejects buffer shorter than 32 bytes")
    void rejects_short_buffer() {
        assertThatThrownBy(() -> SegmentHeader.decode(ByteBuffer.allocate(16)))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("32");
    }
}
