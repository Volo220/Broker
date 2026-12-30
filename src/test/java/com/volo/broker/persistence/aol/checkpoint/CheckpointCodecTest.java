package com.volo.broker.persistence.aol.checkpoint;

import com.volo.broker.persistence.aol.codec.CodecException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CheckpointCodecTest {

    private final CheckpointCodec codec = new CheckpointCodec();

    @Test
    @DisplayName("round-trips empty snapshot with lastAppliedStateSeq = -1")
    void roundTripsEmptySnapshot() {
        CheckpointSnapshot original = CheckpointSnapshot.of(1L, 1_700_000_000_000L, -1L, 0L, List.of());

        ByteBuffer encoded = codec.encode(original);
        CheckpointSnapshot decoded = codec.decode(encoded, 1L);

        assertThat(decoded).isEqualTo(original);
    }

    @Test
    @DisplayName("round-trips snapshot with multiple segments and bitmaps")
    void roundTripsMultiSegmentSnapshot() {
        BitSet bs1 = new BitSet();
        bs1.set(0);
        bs1.set(5);
        bs1.set(127);

        SegmentSnapshot s1 = new SegmentSnapshot(0L, 199L, 197, true, bs1.toByteArray());
        SegmentSnapshot s2 = new SegmentSnapshot(200L, 250L, 51, false, new byte[0]);
        CheckpointSnapshot original = CheckpointSnapshot.of(42L, 1_700_000_123_456L, 5004L, 251L, List.of(s1, s2));

        ByteBuffer encoded = codec.encode(original);
        CheckpointSnapshot decoded = codec.decode(encoded, 42L);

        assertThat(decoded.version()).isEqualTo(CheckpointSnapshot.CURRENT_VERSION);
        assertThat(decoded.generation()).isEqualTo(42L);
        assertThat(decoded.timestampMillis()).isEqualTo(1_700_000_123_456L);
        assertThat(decoded.lastAppliedStateSeq()).isEqualTo(5004L);
        assertThat(decoded.nextQueueOffset()).isEqualTo(251L);
        assertThat(decoded.segments()).hasSize(2);
        assertThat(decoded.segments().get(0).baseOffset()).isZero();
        assertThat(decoded.segments().get(0).lastOffset()).isEqualTo(199L);
        assertThat(decoded.segments().get(0).liveCount()).isEqualTo(197);
        assertThat(decoded.segments().get(0).sealed()).isTrue();
        assertThat(BitSet.valueOf(decoded.segments().get(0).removedBitmapBytes())).isEqualTo(bs1);
        assertThat(decoded.segments().get(1).sealed()).isFalse();
        assertThat(decoded.segments().get(1).removedBitmapBytes()).isEmpty();
    }

    @Test
    @DisplayName("rejects corrupted byte via CRC32C")
    void rejectsCorruptedPayload() {
        CheckpointSnapshot original = CheckpointSnapshot.of(7L, 1000L, 10L, 5L,
                List.of(new SegmentSnapshot(0L, 4L, 3, false, new byte[]{0b0000_0101})));
        ByteBuffer encoded = codec.encode(original);
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        bytes[bytes.length / 2] ^= 0x01;

        assertThatThrownBy(() -> codec.decode(ByteBuffer.wrap(bytes), 7L))
                .isInstanceOf(CodecException.ChecksumMismatchException.class);
    }

    @Test
    @DisplayName("rejects invalid magic, version, generation mismatch, and truncated buffer")
    void rejectsInvalidHeaderAndTruncation() {
        CheckpointSnapshot original = CheckpointSnapshot.of(3L, 1000L, 0L, 1L, List.of());
        ByteBuffer valid = codec.encode(original);

        assertThatThrownBy(() -> codec.decode(valid.duplicate(), 99L))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("generation");

        ByteBuffer shortBuf = valid.duplicate().limit(CheckpointCodec.HEADER_SIZE - 1);
        assertThatThrownBy(() -> codec.decode(shortBuf, 3L))
                .isInstanceOf(CodecException.class);

        byte[] badMagic = new byte[valid.remaining()];
        valid.duplicate().get(badMagic);
        badMagic[0] = 0x00;
        int recomputedCrc = com.volo.broker.persistence.aol.codec.Crc32cChecksum.compute(
                badMagic, 0, badMagic.length - CheckpointCodec.TRAILER_SIZE);
        ByteBuffer badMagicBuf = ByteBuffer.wrap(badMagic);
        badMagicBuf.putInt(badMagic.length - CheckpointCodec.TRAILER_SIZE, recomputedCrc);
        assertThatThrownBy(() -> codec.decode(badMagicBuf, 3L))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("magic");
    }
}
