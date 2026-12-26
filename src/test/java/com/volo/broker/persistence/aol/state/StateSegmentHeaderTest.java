package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("StateSegmentHeader")
class StateSegmentHeaderTest {

    @Test
    @DisplayName("round-trips valid 32-byte header through encode and decode")
    void round_trips_header() {
        StateSegmentHeader header = new StateSegmentHeader(
                StateSegmentHeader.CURRENT_VERSION, (short) 0, 123456L, 1_700_000_000_123L);

        ByteBuffer encoded = header.encode();
        assertThat(encoded.remaining()).isEqualTo(StateSegmentHeader.SIZE);

        StateSegmentHeader decoded = StateSegmentHeader.decode(encoded);
        assertThat(decoded).isEqualTo(header);
    }

    @Test
    @DisplayName("rejects invalid magic bytes")
    void rejects_invalid_magic() {
        ByteBuffer buf = ByteBuffer.allocate(StateSegmentHeader.SIZE);
        buf.put(new StateSegmentHeader(StateSegmentHeader.CURRENT_VERSION, (short) 0, 0L, 1L).encode());
        buf.putInt(0, 0xDEADBEEF);
        buf.flip();

        assertThatThrownBy(() -> StateSegmentHeader.decode(buf))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("magic");
    }

    @Test
    @DisplayName("rejects unsupported header version")
    void rejects_unsupported_version() {
        ByteBuffer buf = ByteBuffer.allocate(StateSegmentHeader.SIZE);
        buf.put(new StateSegmentHeader((short) 99, (short) 0, 0L, 1L).encode());
        buf.flip();

        assertThatThrownBy(() -> StateSegmentHeader.decode(buf))
                .isInstanceOf(CodecException.UnsupportedVersionException.class);
    }

    @Test
    @DisplayName("rejects corrupted CRC32C checksum")
    void rejects_corrupted_crc() {
        ByteBuffer buf = ByteBuffer.allocate(StateSegmentHeader.SIZE);
        buf.put(new StateSegmentHeader(StateSegmentHeader.CURRENT_VERSION, (short) 0, 42L, 999L).encode());
        buf.put(10, (byte) (buf.get(10) ^ 0xFF));
        buf.flip();

        assertThatThrownBy(() -> StateSegmentHeader.decode(buf))
                .isInstanceOf(CodecException.ChecksumMismatchException.class);
    }

    @Test
    @DisplayName("rejects buffer smaller than 32 bytes")
    void rejects_short_buffer() {
        ByteBuffer buf = ByteBuffer.allocate(StateSegmentHeader.SIZE - 1);

        assertThatThrownBy(() -> StateSegmentHeader.decode(buf))
                .isInstanceOf(CodecException.class);
    }
}
