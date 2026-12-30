package com.volo.broker.persistence.aol.io;

import com.volo.broker.persistence.aol.index.SparseIndex;
import com.volo.broker.persistence.aol.segment.DataSegment;
import com.volo.broker.persistence.aol.state.StateJournalSegment;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AolFileFactoryTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("SYSTEM factory creates new file, rejects duplicates, and opens existing at EOF")
    void system_factory_contract() throws IOException {
        Path file = tempDir.resolve("system.log");
        try (AolFile created = AolFileFactory.SYSTEM.createNew(file)) {
            assertThat(created.write(ByteBuffer.wrap(new byte[]{1, 2, 3}))).isZero();
            created.force();
        }
        assertThatThrownBy(() -> AolFileFactory.SYSTEM.createNew(file))
                .isInstanceOf(IOException.class);

        try (AolFile reopened = AolFileFactory.SYSTEM.openExisting(file)) {
            assertThat(reopened.size()).isEqualTo(3L);
            assertThat(reopened.write(ByteBuffer.wrap(new byte[]{4, 5}))).isEqualTo(3L);
            assertThat(reopened.size()).isEqualTo(5L);
        }
    }

    @Test
    @DisplayName("InMemoryAolFileFactory matches AolFile contract including gathering write, truncate, and reopen")
    void in_memory_factory_contract() throws IOException {
        InMemoryAolFileFactory factory = new InMemoryAolFileFactory();
        Path file = Path.of("virtual/00000000000000000000.log");

        assertThatThrownBy(() -> factory.openExisting(file)).isInstanceOf(NoSuchFileException.class);

        try (AolFile created = factory.createNew(file)) {
            ByteBuffer heap = ByteBuffer.wrap(new byte[]{10, 20});
            ByteBuffer direct = ByteBuffer.allocateDirect(2).put(new byte[]{30, 40}).flip();
            assertThat(created.write(new ByteBuffer[]{heap, direct})).isZero();
            assertThat(created.size()).isEqualTo(4L);

            ByteBuffer read = created.read(1, 2);
            assertThat(read.get()).isEqualTo((byte) 20);
            assertThat(read.get()).isEqualTo((byte) 30);

            assertThatThrownBy(() -> created.read(2, 5)).isInstanceOf(EOFException.class);

            created.truncate(2L);
            assertThat(created.size()).isEqualTo(2L);
        }

        assertThatThrownBy(() -> factory.createNew(file)).isInstanceOf(FileAlreadyExistsException.class);

        try (AolFile reopened = factory.openExisting(file)) {
            assertThat(reopened.size()).isEqualTo(2L);
            assertThat(reopened.write(ByteBuffer.wrap(new byte[]{99}))).isEqualTo(2L);
            assertThat(reopened.size()).isEqualTo(3L);
        }
    }

    @Test
    @DisplayName("DataSegment, StateJournalSegment, and SparseIndex work in memory without touching disk")
    void segments_and_index_operate_purely_in_memory() throws IOException {
        InMemoryAolFileFactory factory = new InMemoryAolFileFactory();
        Path nonExistentDir = tempDir.resolve("never-created-on-disk");

        try (DataSegment dataSeg = DataSegment.create(nonExistentDir, 0L, factory);
             StateJournalSegment stateSeg = StateJournalSegment.create(nonExistentDir, 0L, factory);
             SparseIndex index = SparseIndex.create(nonExistentDir, 0L, 64, factory)) {

            assertThat(dataSeg.size()).isEqualTo(32L);
            assertThat(stateSeg.size()).isEqualTo(32L);
            assertThat(index.entryCount()).isZero();
            assertThat(Files.exists(nonExistentDir)).isFalse();
        }
    }
}
