package com.volo.broker.persistence.aol.segment;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.buffer.NettyLeakExtension;
import com.volo.broker.buffer.NettyPayloadAllocator;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.io.AolFileChannel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(NettyLeakExtension.class)
class SegmentTailValidatorTest {

    @TempDir
    Path tempDir;

    private DataRecordCodec codec;
    private SegmentTailValidator validator;

    @BeforeEach
    void setUp() {
        codec = new DataRecordCodec();
        validator = new SegmentTailValidator(codec);
    }

    @Test
    @DisplayName("all valid records are found and no truncation needed")
    void all_valid_records_are_found_and_no_truncation_needed() throws IOException {
        Path file = tempDir.resolve("valid.log");
        try (AolFileChannel seg = AolFileChannel.createNew(file)) {
            for (int i = 0; i < 5; i++) {
                seg.write(codec.encode(msg(i, "q", Map.of(), ("msg" + i).getBytes(), false, 0), i));
            }
            seg.force();

            SegmentTailValidator.ValidationResult result = validator.validate(seg);

            assertThat(result.recordsFound()).isEqualTo(5);
            assertThat(result.truncationNeeded()).isFalse();
            assertThat(result.lastValidPosition()).isEqualTo(seg.size());
        }
    }

    @Test
    @DisplayName("partial tail record is detected and truncation point is correct")
    void partial_tail_record_is_detected_and_truncation_point_is_correct() throws IOException {
        Path file = tempDir.resolve("truncated.log");
        QueuedMessage msg = msg(1L, "q", Map.of(), "hello".getBytes(), false, 0);

        try (AolFileChannel seg = AolFileChannel.createNew(file)) {
            seg.write(codec.encode(msg, 0L));
            seg.write(codec.encode(msg, 1L));
            long validEnd = seg.size();

            ByteBuffer partial = codec.encode(msg, 2L);
            byte[] halfBytes = new byte[partial.remaining() / 2];
            partial.get(halfBytes);
            seg.write(ByteBuffer.wrap(halfBytes));

            SegmentTailValidator.ValidationResult result = validator.validate(seg);

            assertThat(result.recordsFound()).isEqualTo(2);
            assertThat(result.truncationNeeded()).isTrue();
            assertThat(result.lastValidPosition()).isEqualTo(validEnd);
        }
    }

    @Test
    @DisplayName("truncate repairs corrupt tail and revalidation shows clean file")
    void truncate_repairs_corrupt_tail_and_revalidation_shows_clean_file() throws IOException {
        Path file = tempDir.resolve("repair.log");
        QueuedMessage msg = msg(1L, "q", Map.of(), "payload".getBytes(), false, 0);

        try (AolFileChannel seg = AolFileChannel.createNew(file)) {
            seg.write(codec.encode(msg, 0L));
            seg.write(codec.encode(msg, 1L));
            long validEnd = seg.size();

            seg.write(ByteBuffer.wrap(new byte[20]));

            SegmentTailValidator.ValidationResult before = validator.validate(seg);
            assertThat(before.truncationNeeded()).isTrue();

            seg.truncate(before.lastValidPosition());
            assertThat(seg.size()).isEqualTo(validEnd);

            SegmentTailValidator.ValidationResult after = validator.validate(seg);
            assertThat(after.truncationNeeded()).isFalse();
            assertThat(after.recordsFound()).isEqualTo(2);
        }
    }

    @Test
    @DisplayName("releases off-heap NettyPayloadAllocator buffers during tail scan without leaks")
    void releases_off_heap_payloads_during_scan() throws IOException {
        NettyPayloadAllocator allocator = new NettyPayloadAllocator(16);
        DataRecordCodec nettyCodec = new DataRecordCodec(allocator);
        SegmentTailValidator nettyValidator = new SegmentTailValidator(nettyCodec);
        Path file = tempDir.resolve("netty-tail.log");

        try (AolFileChannel seg = AolFileChannel.createNew(file)) {
            for (int i = 0; i < 4; i++) {
                byte[] bytes = ("offheap-payload-" + i + "-padded-above-threshold").getBytes(StandardCharsets.UTF_8);
                QueuedMessage m = new QueuedMessage(
                        i, bytes, Map.of("k", "v"), "q.netty", 1_700_000_000_000L, false, 0);
                seg.write(nettyCodec.encode(m, i));
            }

            SegmentTailValidator.ValidationResult result = nettyValidator.validate(seg);

            assertThat(result.recordsFound()).isEqualTo(4);
            assertThat(result.truncationNeeded()).isFalse();
            assertThat(result.lastValidPosition()).isEqualTo(seg.size());
            assertThat(allocator.liveBuffers()).isZero();
        }
    }

    private static QueuedMessage msg(
            long id, String rk, Map<String, String> headers, byte[] payload, boolean redeliv, int attempts
    ) {
        return new QueuedMessage(id, payload, headers, rk, 1_700_000_000_000L, redeliv, attempts);
    }
}
