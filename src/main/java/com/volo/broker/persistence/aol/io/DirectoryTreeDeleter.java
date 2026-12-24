package com.volo.broker.persistence.aol.io;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Recursively deletes a directory tree, ignoring missing files.
 */
public final class DirectoryTreeDeleter {

    private DirectoryTreeDeleter() {}

    public static void deleteRecursively(Path root) throws IOException {
        Objects.requireNonNull(root, "root must not be null");
        if (!Files.exists(root)) {
            return;
        }

        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                try {
                    Files.deleteIfExists(path);
                } catch (NoSuchFileException ignored) {
                    // Already removed concurrently
                }
            }
        }
    }
}
