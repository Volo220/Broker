package com.volo.broker.persistence.aol.io;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Factory abstraction for creating and opening {@link AolFile} instances.
 */
public interface AolFileFactory {

    AolFile createNew(Path path) throws IOException;

    AolFile openExisting(Path path) throws IOException;

    default void ensureDirectory(Path dir) throws IOException {
        Files.createDirectories(dir);
    }

    default void deleteIfExists(Path path) throws IOException {
        Files.deleteIfExists(path);
    }

    AolFileFactory SYSTEM = new AolFileFactory() {
        @Override
        public AolFile createNew(Path path) throws IOException {
            return AolFileChannel.createNew(path);
        }

        @Override
        public AolFile openExisting(Path path) throws IOException {
            return AolFileChannel.openExisting(path);
        }
    };
}
