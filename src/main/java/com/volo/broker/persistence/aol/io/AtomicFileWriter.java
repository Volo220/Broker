package com.volo.broker.persistence.aol.io;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/**
 * Executes crash-safe atomic file writes and replacements via write-force-rename over temporary files.
 */
public final class AtomicFileWriter {

    @FunctionalInterface
    public interface TempFilePopulator {
        void populate(Path tempFile) throws IOException;
    }

    private AtomicFileWriter() {}

    public static Path defaultTempPath(Path targetFile) {
        Objects.requireNonNull(targetFile, "targetFile must not be null");
        return targetFile.resolveSibling(targetFile.getFileName().toString() + ".tmp");
    }

    public static void writeAtomically(Path targetFile, byte[] content) throws IOException {
        Objects.requireNonNull(content, "content must not be null");
        writeAtomically(targetFile, defaultTempPath(targetFile), ByteBuffer.wrap(content));
    }

    public static void writeAtomically(Path targetFile, ByteBuffer content) throws IOException {
        writeAtomically(targetFile, defaultTempPath(targetFile), content);
    }

    public static void writeAtomically(Path targetFile, Path tempFile, ByteBuffer content) throws IOException {
        Objects.requireNonNull(content, "content must not be null");
        ByteBuffer slice = content.slice();
        replaceAtomically(targetFile, tempFile, tmp -> writeAndForce(tmp, slice));
    }

    public static void replaceAtomically(Path targetFile, Path tempFile, TempFilePopulator populator)
            throws IOException {
        Objects.requireNonNull(targetFile, "targetFile must not be null");
        Objects.requireNonNull(tempFile, "tempFile must not be null");
        Objects.requireNonNull(populator, "populator must not be null");

        ensureParentDirectory(targetFile);
        ensureParentDirectory(tempFile);
        Files.deleteIfExists(tempFile);

        try {
            populator.populate(tempFile);
            AtomicFileRenamer.rename(tempFile, targetFile);
        } catch (IOException | RuntimeException e) {
            deleteQuietly(tempFile);
            throw e;
        }
    }

    private static void writeAndForce(Path tempFile, ByteBuffer data) throws IOException {
        try (FileChannel channel = FileChannel.open(tempFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            while (data.hasRemaining()) {
                channel.write(data);
            }
            channel.force(true);
        }
    }

    private static void ensureParentDirectory(Path file) throws IOException {
        Path parent = file.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
        }
    }
}
