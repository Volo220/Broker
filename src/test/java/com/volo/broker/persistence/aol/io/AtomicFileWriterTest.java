package com.volo.broker.persistence.aol.io;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AtomicFileWriterTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("writeAtomically(byte[]) creates nested parents, writes target, and leaves no .tmp file")
    void write_atomically_bytes_creates_parents_and_cleans_tmp() throws IOException {
        Path target = tempDir.resolve("nested/dir/data.json");
        byte[] payload = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);

        AtomicFileWriter.writeAtomically(target, payload);

        assertThat(Files.readAllBytes(target)).isEqualTo(payload);
        assertThat(Files.exists(AtomicFileWriter.defaultTempPath(target))).isFalse();
    }

    @Test
    @DisplayName("writeAtomically(ByteBuffer) handles read-only slice and overwrites existing target")
    void write_atomically_buffer_overwrites_existing() throws IOException {
        Path target = tempDir.resolve("state.bin");
        AtomicFileWriter.writeAtomically(target, new byte[]{1, 2, 3});

        ByteBuffer full = ByteBuffer.wrap(new byte[]{99, 10, 20, 30, 88});
        full.position(1).limit(4);
        ByteBuffer readOnlySlice = full.slice().asReadOnlyBuffer();

        AtomicFileWriter.writeAtomically(target, readOnlySlice);

        assertThat(Files.readAllBytes(target)).containsExactly(10, 20, 30);
        assertThat(Files.exists(AtomicFileWriter.defaultTempPath(target))).isFalse();
    }

    @Test
    @DisplayName("writeAtomically with custom temp path uses and removes custom temp file")
    void write_atomically_custom_tmp_path() throws IOException {
        Path target = tempDir.resolve("checkpoint-00000001.snapshot");
        Path customTmp = tempDir.resolve("checkpoint-00000001.tmp");

        AtomicFileWriter.writeAtomically(target, customTmp, ByteBuffer.wrap(new byte[]{7, 8, 9}));

        assertThat(Files.readAllBytes(target)).containsExactly(7, 8, 9);
        assertThat(Files.exists(customTmp)).isFalse();
    }

    @Test
    @DisplayName("replaceAtomically cleans stale tmp before populating and preserves target on failure")
    void replace_atomically_cleans_stale_tmp_and_preserves_target_on_error() throws IOException {
        Path target = tempDir.resolve("00000000000000000000.idx");
        Path customTmp = tempDir.resolve("00000000000000000000.idx.tmp");
        Files.write(target, new byte[]{1, 2, 3});
        Files.write(customTmp, new byte[]{99, 99, 99});

        assertThatThrownBy(() -> AtomicFileWriter.replaceAtomically(target, customTmp, tmp -> {
            assertThat(Files.exists(tmp)).isFalse();
            Files.write(tmp, new byte[]{4, 5});
            throw new IOException("simulated failure");
        })).isInstanceOf(IOException.class).hasMessage("simulated failure");

        assertThat(Files.readAllBytes(target)).containsExactly(1, 2, 3);
        assertThat(Files.exists(customTmp)).isFalse();

        assertThatThrownBy(() -> AtomicFileWriter.replaceAtomically(target, customTmp, tmp -> {
            Files.write(tmp, new byte[]{6});
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class).hasMessage("boom");

        assertThat(Files.readAllBytes(target)).containsExactly(1, 2, 3);
        assertThat(Files.exists(customTmp)).isFalse();
    }

    @Test
    @DisplayName("null arguments throw NullPointerException")
    void null_arguments_rejected() {
        Path target = tempDir.resolve("a.txt");
        Path tmp = tempDir.resolve("a.txt.tmp");

        assertThatThrownBy(() -> AtomicFileWriter.defaultTempPath(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AtomicFileWriter.writeAtomically(null, new byte[]{1}))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AtomicFileWriter.writeAtomically(target, (byte[]) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AtomicFileWriter.writeAtomically(target, (ByteBuffer) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AtomicFileWriter.replaceAtomically(target, tmp, null))
                .isInstanceOf(NullPointerException.class);
    }
}
