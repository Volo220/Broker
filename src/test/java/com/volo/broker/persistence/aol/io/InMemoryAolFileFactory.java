package com.volo.broker.persistence.aol.io;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory {@link AolFileFactory} for fast unit tests without touching the filesystem.
 */
public final class InMemoryAolFileFactory implements AolFileFactory {

    private final ConcurrentMap<Path, byte[]> files = new ConcurrentHashMap<>();
    private final Set<Path> directories = ConcurrentHashMap.newKeySet();

    @Override
    public AolFile createNew(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        byte[] empty = new byte[0];
        if (files.putIfAbsent(path, empty) != null) {
            throw new FileAlreadyExistsException(path.toString());
        }
        return new InMemoryAolFile(path, empty, this);
    }

    @Override
    public AolFile openExisting(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        byte[] existing = files.get(path);
        if (existing == null) {
            throw new NoSuchFileException(path.toString());
        }
        return new InMemoryAolFile(path, existing, this);
    }

    @Override
    public void ensureDirectory(Path dir) {
        directories.add(Objects.requireNonNull(dir, "dir"));
    }

    @Override
    public void deleteIfExists(Path path) {
        files.remove(Objects.requireNonNull(path, "path"));
    }

    public boolean exists(Path path) {
        return files.containsKey(path);
    }

    public boolean directoryExists(Path dir) {
        return directories.contains(dir);
    }

    void update(Path path, byte[] bytes) {
        files.put(path, bytes);
    }
}
