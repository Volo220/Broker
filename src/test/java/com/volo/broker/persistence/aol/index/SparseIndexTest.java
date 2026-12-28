package com.volo.broker.persistence.aol.index;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.segment.SegmentHeader;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("SparseIndex")
class SparseIndexTest {

    @TempDir
    Path indexDir;

    @Test
    @DisplayName("creates .idx with 32-byte header and appends 16-byte entries")
    void createsAndAppendsEntries() throws IOException {
        try (SparseIndex index = SparseIndex.create(indexDir, 100L, 4)) {
            assertThat(index.entryCount()).isZero();
            assertThat(index.lastEntry()).isEmpty();
            assertThat(index.indexInterval()).isEqualTo(4);
            assertThat(index.path()).isEqualTo(indexDir.resolve("00000000000000000100.idx"));

            index.append(100L, 32L);
            index.append(104L, 512L);
            index.append(108L, 1024L);

            assertThat(index.entryCount()).isEqualTo(3L);
            assertThat(index.lastEntry()).contains(new SparseIndexEntry(108L, 1024L));
            assertThat(Files.size(index.path())).isEqualTo(SparseIndexHeader.SIZE + 3L * SparseIndexEntry.SIZE);
        }
    }

    @Test
    @DisplayName("lookupFloorPosition performs binary search for exact, floor, above-last, and below-base offsets")
    void lookupFloorPositionCoversAllCases() throws IOException {
        try (SparseIndex index = SparseIndex.create(indexDir, 10L, 4)) {
            // Empty index returns SegmentHeader.SIZE for offsets >= baseOffset, empty for < baseOffset
            assertThat(index.lookupFloorPosition(9L)).isEmpty();
            assertThat(index.lookupFloorPosition(10L)).isEqualTo(OptionalLong.of(SegmentHeader.SIZE));

            index.append(10L, 32L);
            index.append(14L, 200L);
            index.append(18L, 450L);
            index.append(22L, 700L);

            // Below baseOffset
            assertThat(index.lookupFloorPosition(9L)).isEmpty();
            // Exact matches (first, middle, last)
            assertThat(index.lookupFloorPosition(10L)).isEqualTo(OptionalLong.of(32L));
            assertThat(index.lookupFloorPosition(14L)).isEqualTo(OptionalLong.of(200L));
            assertThat(index.lookupFloorPosition(22L)).isEqualTo(OptionalLong.of(700L));
            // Between entries -> floor
            assertThat(index.lookupFloorPosition(11L)).isEqualTo(OptionalLong.of(32L));
            assertThat(index.lookupFloorPosition(17L)).isEqualTo(OptionalLong.of(200L));
            assertThat(index.lookupFloorPosition(21L)).isEqualTo(OptionalLong.of(450L));
            // Above last entry -> last entry position
            assertThat(index.lookupFloorPosition(99L)).isEqualTo(OptionalLong.of(700L));
        }
    }

    @Test
    @DisplayName("openExisting rejects file with non-multiple entry length")
    void openExistingRejectsPartialEntry() throws IOException {
        Path path;
        try (SparseIndex index = SparseIndex.create(indexDir, 0L, 4)) {
            index.append(0L, 32L);
            path = index.path();
        }
        // Append 5 trailing garbage bytes
        Files.write(path, new byte[]{1, 2, 3, 4, 5}, StandardOpenOption.APPEND);

        assertThatThrownBy(() -> SparseIndex.openExisting(path, 0L, 4))
                .isInstanceOf(CodecException.class)
                .hasMessageContaining("entry");
    }

    @Test
    @DisplayName("openExisting rejects mismatched baseOffset or interval")
    void openExistingRejectsHeaderMismatch() throws IOException {
        Path path;
        try (SparseIndex index = SparseIndex.create(indexDir, 10L, 4)) {
            path = index.path();
        }

        assertThatThrownBy(() -> SparseIndex.openExisting(path, 20L, 4))
                .isInstanceOf(CodecException.class);
        assertThatThrownBy(() -> SparseIndex.openExisting(path, 10L, 8))
                .isInstanceOf(CodecException.class);
    }

    @Test
    @DisplayName("SparseIndexEntry validates non-negative offset and position >= SegmentHeader.SIZE")
    void entryValidatesBounds() {
        assertThatThrownBy(() -> new SparseIndexEntry(-1L, 32L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SparseIndexEntry(0L, 16L))
                .isInstanceOf(IllegalArgumentException.class);
        ByteBuffer buf = new SparseIndexEntry(5L, 64L).encode();
        assertThat(buf.remaining()).isEqualTo(SparseIndexEntry.SIZE);
        assertThat(SparseIndexEntry.decode(buf)).isEqualTo(new SparseIndexEntry(5L, 64L));
    }
}
