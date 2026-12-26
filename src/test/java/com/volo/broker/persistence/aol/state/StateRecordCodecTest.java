package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("StateRecordCodec")
class StateRecordCodecTest {

    private final StateRecordCodec codec = new StateRecordCodec();

    @ParameterizedTest
    @EnumSource(StateOpType.class)
    @DisplayName("round-trips ACK and DROP records in fixed 36-byte frame")
    void round_trips_record(StateOpType opType) {
        StateRecord record = new StateRecord(42L, opType, 987654L, 1_700_000_000_555L);

        ByteBuffer encoded = codec.encode(record);
        assertThat(encoded.remaining()).isEqualTo(StateRecordCodec.RECORD_SIZE);

        StateRecord decoded = codec.decode(encoded);
        assertThat(decoded).isEqualTo(record);
    }

    @Test
    @DisplayName("rejects corrupted CRC32C checksum")
    void rejects_corrupted_crc() {
        ByteBuffer buf = ByteBuffer.allocate(StateRecordCodec.RECORD_SIZE);
        buf.put(codec.encode(new StateRecord(1L, StateOpType.ACK, 100L, 1000L)));
        buf.put(20, (byte) (buf.get(20) ^ 0x01));
        buf.flip();

        assertThatThrownBy(() -> codec.decode(buf))
                .isInstanceOf(CodecException.ChecksumMismatchException.class);
    }

    @Test
    @DisplayName("rejects unexpected recordLength")
    void rejects_invalid_record_length() {
        ByteBuffer buf = ByteBuffer.allocate(StateRecordCodec.RECORD_SIZE);
        buf.put(codec.encode(new StateRecord(1L, StateOpType.ACK, 100L, 1000L)));
        buf.putInt(0, 999);
        buf.flip();

        assertThatThrownBy(() -> codec.decode(buf))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("recordLength");
    }

    @Test
    @DisplayName("rejects unknown opType code")
    void rejects_unknown_op_type() {
        assertThatThrownBy(() -> StateOpType.fromCode((byte) 77))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("StateOpType");
    }

    @Test
    @DisplayName("rejects unsupported record version")
    void rejects_unsupported_version() {
        ByteBuffer buf = ByteBuffer.allocate(StateRecordCodec.RECORD_SIZE);
        buf.put(codec.encode(new StateRecord(1L, StateOpType.DROP, 100L, 1000L)));
        buf.put(4, (byte) 9);
        buf.flip();

        assertThatThrownBy(() -> codec.decode(buf))
                .isInstanceOf(CodecException.UnsupportedVersionException.class);
    }
}
