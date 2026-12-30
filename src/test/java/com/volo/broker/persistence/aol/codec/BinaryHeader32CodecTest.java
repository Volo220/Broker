package com.volo.broker.persistence.aol.codec;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BinaryHeader32CodecTest {

    private static final int MAGIC_LONG = 0x414F4C44;
    private static final int MAGIC_INT = 0x414F4C49;
    private static final short VERSION = 1;

    @Test
    @DisplayName("encodeWithLongMeta and decodeWithLongMeta preserve exact byte layout and round-trip")
    void long_meta_round_trip_and_byte_layout() {
        ByteBuffer encoded = BinaryHeader32Codec.encodeWithLongMeta(
                MAGIC_LONG, VERSION, (short) 7, 123456L, 1_700_000_000_000L);

        assertThat(encoded.isReadOnly()).isTrue();
        assertThat(encoded.remaining()).isEqualTo(32);

        ByteBuffer raw = encoded.duplicate();
        assertThat(raw.getInt(0)).isEqualTo(MAGIC_LONG);
        assertThat(raw.getShort(4)).isEqualTo(VERSION);
        assertThat(raw.getShort(6)).isEqualTo((short) 7);
        assertThat(raw.getLong(8)).isEqualTo(123456L);
        assertThat(raw.getLong(16)).isEqualTo(1_700_000_000_000L);
        assertThat(raw.getInt(24)).isZero();
        assertThat(raw.getInt(28)).isEqualTo(Crc32cChecksum.compute(encoded.slice(0, 28)));

        BinaryHeader32Codec.LongMetaHeader decoded = BinaryHeader32Codec.decodeWithLongMeta(
                encoded, MAGIC_LONG, VERSION, "SegmentHeader");
        assertThat(decoded.version()).isEqualTo(VERSION);
        assertThat(decoded.flags()).isEqualTo((short) 7);
        assertThat(decoded.baseId()).isEqualTo(123456L);
        assertThat(decoded.metaLong()).isEqualTo(1_700_000_000_000L);
        assertThat(encoded.remaining()).isZero();
    }

    @Test
    @DisplayName("encodeWithIntMeta and decodeWithIntMeta preserve exact byte layout and round-trip")
    void int_meta_round_trip_and_byte_layout() {
        ByteBuffer encoded = BinaryHeader32Codec.encodeWithIntMeta(
                MAGIC_INT, VERSION, (short) 3, 98765L, 64);

        assertThat(encoded.isReadOnly()).isTrue();
        assertThat(encoded.remaining()).isEqualTo(32);

        ByteBuffer raw = encoded.duplicate();
        assertThat(raw.getInt(0)).isEqualTo(MAGIC_INT);
        assertThat(raw.getShort(4)).isEqualTo(VERSION);
        assertThat(raw.getShort(6)).isEqualTo((short) 3);
        assertThat(raw.getLong(8)).isEqualTo(98765L);
        assertThat(raw.getInt(16)).isEqualTo(64);
        assertThat(raw.getLong(20)).isZero();
        assertThat(raw.getInt(28)).isEqualTo(Crc32cChecksum.compute(encoded.slice(0, 28)));

        BinaryHeader32Codec.IntMetaHeader decoded = BinaryHeader32Codec.decodeWithIntMeta(
                encoded, MAGIC_INT, VERSION, "SparseIndexHeader");
        assertThat(decoded.version()).isEqualTo(VERSION);
        assertThat(decoded.flags()).isEqualTo((short) 3);
        assertThat(decoded.baseId()).isEqualTo(98765L);
        assertThat(decoded.metaInt()).isEqualTo(64);
        assertThat(encoded.remaining()).isZero();
    }

    @Test
    @DisplayName("decode from non-zero buffer position advances position by exactly 32 bytes")
    void decode_from_nonzero_position() {
        ByteBuffer header = BinaryHeader32Codec.encodeWithLongMeta(MAGIC_LONG, VERSION, (short) 0, 42L, 999L);
        ByteBuffer larger = ByteBuffer.allocate(64);
        larger.position(10);
        larger.put(header);
        larger.position(10).limit(50);

        BinaryHeader32Codec.LongMetaHeader decoded = BinaryHeader32Codec.decodeWithLongMeta(
                larger, MAGIC_LONG, VERSION, "SegmentHeader");

        assertThat(decoded.baseId()).isEqualTo(42L);
        assertThat(decoded.metaLong()).isEqualTo(999L);
        assertThat(larger.position()).isEqualTo(42);
    }

    @Test
    @DisplayName("rejects buffers smaller than 32 bytes, wrong magic, and unsupported version")
    void rejects_invalid_size_magic_and_version() {
        assertThatThrownBy(() -> BinaryHeader32Codec.decodeWithLongMeta(
                ByteBuffer.allocate(31), MAGIC_LONG, VERSION, "SegmentHeader"))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("32");

        ByteBuffer wrongMagic = BinaryHeader32Codec.encodeWithLongMeta(0x11223344, VERSION, (short) 0, 1L, 1L);
        assertThatThrownBy(() -> BinaryHeader32Codec.decodeWithLongMeta(
                wrongMagic, MAGIC_LONG, VERSION, "SegmentHeader"))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("magic");

        ByteBuffer wrongVersion = BinaryHeader32Codec.encodeWithIntMeta(MAGIC_INT, (short) 9, (short) 0, 1L, 64);
        assertThatThrownBy(() -> BinaryHeader32Codec.decodeWithIntMeta(
                wrongVersion, MAGIC_INT, VERSION, "SparseIndexHeader"))
                .isInstanceOf(CodecException.UnsupportedVersionException.class);
    }

    @Test
    @DisplayName("detects single-byte corruption anywhere in [6..31] via ChecksumMismatchException")
    void detects_crc_corruption_with_base_id() {
        ByteBuffer valid = BinaryHeader32Codec.encodeWithLongMeta(MAGIC_LONG, VERSION, (short) 0, 777L, 1234L);
        byte[] baseline = new byte[32];
        valid.get(baseline);

        for (int pos = 6; pos < 32; pos++) {
            final int bytePos = pos;
            byte[] corrupted = baseline.clone();
            corrupted[pos] ^= 0x01;
            ByteBuffer buf = ByteBuffer.wrap(corrupted);
            assertThatThrownBy(() -> BinaryHeader32Codec.decodeWithLongMeta(buf, MAGIC_LONG, VERSION, "SegmentHeader"))
                    .isInstanceOf(CodecException.ChecksumMismatchException.class)
                    .satisfies(ex -> {
                        var cme = (CodecException.ChecksumMismatchException) ex;
                        if (bytePos >= 8 && bytePos < 16) {
                            assertThat(cme.queueOffset()).isNotEqualTo(777L);
                        } else {
                            assertThat(cme.queueOffset()).isEqualTo(777L);
                        }
                    });
        }
    }
}
