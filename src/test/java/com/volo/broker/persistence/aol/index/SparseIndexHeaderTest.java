package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.codec.CodecException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("SparseIndexHeader")
class SparseIndexHeaderTest {

    @Test
    @DisplayName("round-trips encode and decode with valid fields")
    void roundTripsValidHeader() {
        SparseIndexHeader original = new SparseIndexHeader(
                SparseIndexHeader.CURRENT_VERSION, (short) 0, 1024L, 64);

        ByteBuffer encoded = original.encode();
        assertThat(encoded.remaining()).isEqualTo(SparseIndexHeader.SIZE);

        SparseIndexHeader decoded = SparseIndexHeader.decode(encoded);
        assertThat(decoded).isEqualTo(original);
    }

    @Test
    @DisplayName("rejects buffer with invalid magic")
    void rejectsInvalidMagic() {
        ByteBuffer buf = ByteBuffer.allocate(SparseIndexHeader.SIZE);
        buf.putInt(0x12345678);
        buf.putShort(SparseIndexHeader.CURRENT_VERSION);
        buf.putShort((short) 0);
        buf.putLong(0L);
        buf.putInt(64);
        buf.putLong(0L);
        buf.putInt(0);
        buf.flip();

        assertThatThrownBy(() -> SparseIndexHeader.decode(buf))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("magic");
    }

    @Test
    @DisplayName("rejects unsupported version")
    void rejectsUnsupportedVersion() {
        ByteBuffer buf = ByteBuffer.allocate(SparseIndexHeader.SIZE);
        buf.putInt(SparseIndexHeader.MAGIC);
        buf.putShort((short) 99);
        buf.putShort((short) 0);
        buf.putLong(0L);
        buf.putInt(64);
        buf.putLong(0L);
        buf.putInt(0);
        buf.flip();

        assertThatThrownBy(() -> SparseIndexHeader.decode(buf))
                .isInstanceOf(CodecException.UnsupportedVersionException.class);
    }

    @Test
    @DisplayName("rejects corrupted CRC32C")
    void rejectsCorruptedCrc() {
        ByteBuffer encoded = new SparseIndexHeader(
                SparseIndexHeader.CURRENT_VERSION, (short) 0, 42L, 64).encode();
        ByteBuffer mutable = ByteBuffer.allocate(SparseIndexHeader.SIZE);
        mutable.put(encoded);
        mutable.putLong(8, 999L); // corrupt baseOffset
        mutable.flip();

        assertThatThrownBy(() -> SparseIndexHeader.decode(mutable))
                .isInstanceOf(CodecException.ChecksumMismatchException.class);
    }

    @Test
    @DisplayName("rejects indexInterval < 1")
    void rejectsNonPositiveInterval() {
        assertThatThrownBy(() -> new SparseIndexHeader(
                SparseIndexHeader.CURRENT_VERSION, (short) 0, 0L, 0))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new SparseIndexPolicy(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("rejects buffer smaller than 32 bytes")
    void rejectsTruncatedBuffer() {
        ByteBuffer small = ByteBuffer.allocate(SparseIndexHeader.SIZE - 1);

        assertThatThrownBy(() -> SparseIndexHeader.decode(small))
                .isInstanceOf(CodecException.class);
    }
}
