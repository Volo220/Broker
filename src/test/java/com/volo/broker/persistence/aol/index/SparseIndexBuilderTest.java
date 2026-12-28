package com.volo.broker.persistence.aol.index;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.segment.DataSegment;
import com.volo.broker.persistence.aol.segment.SegmentHeader;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("SparseIndexBuilder")
class SparseIndexBuilderTest {

    @TempDir
    Path tempDir;

    private final DataRecordCodec codec = new DataRecordCodec();
    private final SparseIndexBuilder builder = new SparseIndexBuilder();

    @Test
    @DisplayName("rebuilds .idx from .log with interval=4 (20 records -> 5 index entries)")
    void rebuildsFromLogWithInterval() throws IOException {
        Path dataDir = Files.createDirectories(tempDir.resolve("data"));
        Path indexDir = Files.createDirectories(tempDir.resolve("index"));
        SparseIndexPolicy policy = new SparseIndexPolicy(4);

        long[] positions = new long[20];
        try (DataSegment segment = DataSegment.create(dataDir, 0L)) {
            for (int i = 0; i < 20; i++) {
                positions[i] = segment.append(codec.encodeSlices(msg(i), i), i);
            }

            try (SparseIndex rebuilt = builder.rebuild(segment, indexDir, policy)) {
                assertThat(rebuilt.entryCount()).isEqualTo(5L);
                assertThat(rebuilt.lookupFloorPosition(0L)).isEqualTo(OptionalLong.of(positions[0]));
                assertThat(rebuilt.lookupFloorPosition(4L)).isEqualTo(OptionalLong.of(positions[4]));
                assertThat(rebuilt.lookupFloorPosition(8L)).isEqualTo(OptionalLong.of(positions[8]));
                assertThat(rebuilt.lookupFloorPosition(12L)).isEqualTo(OptionalLong.of(positions[12]));
                assertThat(rebuilt.lookupFloorPosition(16L)).isEqualTo(OptionalLong.of(positions[16]));
                assertThat(rebuilt.lookupFloorPosition(19L)).isEqualTo(OptionalLong.of(positions[16]));
                assertThat(builder.isConsistent(rebuilt, segment, 4)).isTrue();
            }
        }
    }

    @Test
    @DisplayName("openOrRebuild creates index when missing")
    void openOrRebuildCreatesWhenMissing() throws IOException {
        Path dataDir = Files.createDirectories(tempDir.resolve("data"));
        Path indexDir = Files.createDirectories(tempDir.resolve("index"));
        SparseIndexPolicy policy = new SparseIndexPolicy(4);

        try (DataSegment segment = DataSegment.create(dataDir, 0L)) {
            for (int i = 0; i < 10; i++) {
                segment.append(codec.encodeSlices(msg(i), i), i);
            }

            try (SparseIndex index = builder.openOrRebuild(segment, indexDir, policy)) {
                assertThat(index.entryCount()).isEqualTo(3L); // offsets 0, 4, 8
                assertThat(Files.exists(indexDir.resolve("00000000000000000000.idx"))).isTrue();
            }
        }
    }

    @Test
    @DisplayName("openOrRebuild rebuilds when .idx has corrupt CRC, truncated entry, or garbage bytes")
    void openOrRebuildRebuildsWhenCorrupt() throws IOException {
        Path dataDir = Files.createDirectories(tempDir.resolve("data"));
        Path indexDir = Files.createDirectories(tempDir.resolve("index"));
        SparseIndexPolicy policy = new SparseIndexPolicy(4);

        try (DataSegment segment = DataSegment.create(dataDir, 0L)) {
            for (int i = 0; i < 9; i++) {
                segment.append(codec.encodeSlices(msg(i), i), i);
            }
            Path idxPath = indexDir.resolve("00000000000000000000.idx");
            Files.write(idxPath, new byte[]{1, 2, 3, 4, 5, 6, 7, 8});

            try (SparseIndex index = builder.openOrRebuild(segment, indexDir, policy)) {
                assertThat(index.entryCount()).isEqualTo(3L); // 0, 4, 8
                assertThat(builder.isConsistent(index, segment, 4)).isTrue();
            }
        }
    }

    @Test
    @DisplayName("openOrRebuild rebuilds when indexInterval changed")
    void openOrRebuildRebuildsWhenIntervalChanged() throws IOException {
        Path dataDir = Files.createDirectories(tempDir.resolve("data"));
        Path indexDir = Files.createDirectories(tempDir.resolve("index"));

        try (DataSegment segment = DataSegment.create(dataDir, 0L)) {
            for (int i = 0; i < 16; i++) {
                segment.append(codec.encodeSlices(msg(i), i), i);
            }
            try (SparseIndex oldIdx = builder.rebuild(segment, indexDir, new SparseIndexPolicy(4))) {
                assertThat(oldIdx.entryCount()).isEqualTo(4L);
            }

            try (SparseIndex newIdx = builder.openOrRebuild(segment, indexDir, new SparseIndexPolicy(8))) {
                assertThat(newIdx.indexInterval()).isEqualTo(8);
                assertThat(newIdx.entryCount()).isEqualTo(2L); // 0, 8
            }
        }
    }

    @Test
    @DisplayName("openOrRebuild rebuilds when index lags behind log or points past truncated log")
    void openOrRebuildRebuildsWhenLaggingOrStale() throws IOException {
        Path dataDir = Files.createDirectories(tempDir.resolve("data"));
        Path indexDir = Files.createDirectories(tempDir.resolve("index"));
        SparseIndexPolicy policy = new SparseIndexPolicy(4);

        try (DataSegment segment = DataSegment.create(dataDir, 0L)) {
            for (int i = 0; i < 10; i++) {
                segment.append(codec.encodeSlices(msg(i), i), i);
            }
            // Write an index with only entry 0 (lagging by 9 records >= interval 4)
            try (SparseIndex lagging = SparseIndex.create(indexDir, 0L, 4)) {
                lagging.append(0L, SegmentHeader.SIZE);
                assertThat(builder.isConsistent(lagging, segment, 4)).isFalse();
            }

            try (SparseIndex rebuilt = builder.openOrRebuild(segment, indexDir, policy)) {
                assertThat(rebuilt.entryCount()).isEqualTo(3L);
            }

            // Now simulate tail truncation of .log so last index entry points past EOF
            segment.file().truncate(SegmentHeader.SIZE + 10);
            try (SparseIndex afterTruncate = builder.openOrRebuild(segment, indexDir, policy)) {
                assertThat(afterTruncate.entryCount()).isZero();
            }
        }
    }

    private static QueuedMessage msg(int id) {
        return new QueuedMessage(
                id, ("payload-" + id).getBytes(), Map.of(), "rk", 1_700_000_000_000L, false, 0);
    }
}
