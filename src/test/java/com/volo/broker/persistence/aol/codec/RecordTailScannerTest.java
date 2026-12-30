package com.volo.broker.persistence.aol.codec;

import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.InMemoryAolFileFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecordTailScannerTest {

    private final InMemoryAolFileFactory factory = new InMemoryAolFileFactory();

    @Test
    @DisplayName("returns zero records and no truncation when file size equals startPosition")
    void empty_tail_at_start_position() throws IOException {
        Path path = Path.of("tail/empty.log");
        try (AolFile file = factory.createNew(path)) {
            file.write(ByteBuffer.allocate(32));

            RecordTailScanner.TailScanResult result = RecordTailScanner.scan(
                    file, 32L, -1L, (f, pos, size, seq) -> Optional.empty());

            assertThat(result.lastValidPosition()).isEqualTo(32L);
            assertThat(result.lastSequence()).isEqualTo(-1L);
            assertThat(result.recordsFound()).isZero();
            assertThat(result.truncationNeeded()).isFalse();
        }
    }

    @Test
    @DisplayName("scans all valid frames to EOF without truncation")
    void valid_frames_to_eof() throws IOException {
        Path path = Path.of("tail/valid.log");
        try (AolFile file = factory.createNew(path)) {
            file.write(ByteBuffer.allocate(30));

            RecordTailScanner.TailScanResult result = RecordTailScanner.scan(
                    file, 0L, -1L, (f, pos, size, seq) -> {
                        if (pos + 10 <= size) {
                            return Optional.of(new RecordTailScanner.FrameStep(pos + 10, seq + 1L));
                        }
                        return Optional.empty();
                    });

            assertThat(result.lastValidPosition()).isEqualTo(30L);
            assertThat(result.lastSequence()).isEqualTo(2L);
            assertThat(result.recordsFound()).isEqualTo(3);
            assertThat(result.truncationNeeded()).isFalse();
        }
    }

    @Test
    @DisplayName("stops at partial tail when frameReader returns empty")
    void stops_at_partial_tail() throws IOException {
        Path path = Path.of("tail/partial.log");
        try (AolFile file = factory.createNew(path)) {
            file.write(ByteBuffer.allocate(25));

            RecordTailScanner.TailScanResult result = RecordTailScanner.scan(
                    file, 0L, 10L, (f, pos, size, seq) -> {
                        if (pos + 10 <= size) {
                            return Optional.of(new RecordTailScanner.FrameStep(pos + 10, seq + 1L));
                        }
                        return Optional.empty();
                    });

            assertThat(result.lastValidPosition()).isEqualTo(20L);
            assertThat(result.lastSequence()).isEqualTo(12L);
            assertThat(result.recordsFound()).isEqualTo(2);
            assertThat(result.truncationNeeded()).isTrue();
        }
    }

    @Test
    @DisplayName("catches CodecException and marks truncationNeeded without losing prior valid position")
    void catches_codec_exception() throws IOException {
        Path path = Path.of("tail/corrupt.log");
        try (AolFile file = factory.createNew(path)) {
            file.write(ByteBuffer.allocate(30));

            RecordTailScanner.TailScanResult result = RecordTailScanner.scan(
                    file, 0L, -1L, (f, pos, size, seq) -> {
                        if (pos >= 10L) {
                            throw new CodecException("corrupt CRC");
                        }
                        return Optional.of(new RecordTailScanner.FrameStep(pos + 10, seq + 1L));
                    });

            assertThat(result.lastValidPosition()).isEqualTo(10L);
            assertThat(result.lastSequence()).isZero();
            assertThat(result.recordsFound()).isEqualTo(1);
            assertThat(result.truncationNeeded()).isTrue();
        }
    }

    @Test
    @DisplayName("propagates IOException instead of swallowing device read errors")
    void propagates_io_exception() throws IOException {
        Path path = Path.of("tail/io-err.log");
        try (AolFile file = factory.createNew(path)) {
            file.write(ByteBuffer.allocate(16));

            assertThatThrownBy(() -> RecordTailScanner.scan(file, 0L, 0L, (f, pos, size, seq) -> {
                throw new IOException("disk I/O error");
            })).isInstanceOf(IOException.class).hasMessage("disk I/O error");
        }
    }

    @Test
    @DisplayName("rejects out-of-range startPosition")
    void rejects_invalid_start_position() throws IOException {
        Path path = Path.of("tail/bounds.log");
        try (AolFile file = factory.createNew(path)) {
            file.write(ByteBuffer.allocate(16));

            assertThatThrownBy(() -> RecordTailScanner.scan(file, -1L, 0L, (f, pos, size, seq) -> Optional.empty()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> RecordTailScanner.scan(file, 17L, 0L, (f, pos, size, seq) -> Optional.empty()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
