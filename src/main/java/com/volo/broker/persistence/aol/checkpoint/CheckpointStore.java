package com.volo.broker.persistence.aol.checkpoint;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.io.AtomicFileRenamer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

/**
 * Persists, rotates, and loads atomic {@code checkpoint-%08d.snapshot} files.
 */
public final class CheckpointStore {

    private static final Logger log = LoggerFactory.getLogger(CheckpointStore.class);
    private static final String PREFIX = "checkpoint-";
    private static final String SNAPSHOT_SUFFIX = ".snapshot";
    private static final String TMP_SUFFIX = ".tmp";

    private record SnapshotFile(long generation, Path path) {}

    private final CheckpointCodec codec;

    public CheckpointStore() {
        this(new CheckpointCodec());
    }

    public CheckpointStore(CheckpointCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    public static String formatSnapshotName(long generation) {
        return "checkpoint-%08d.snapshot".formatted(generation);
    }

    public static String formatTempName(long generation) {
        return "checkpoint-%08d.tmp".formatted(generation);
    }

    public Path write(Path checkpointDir, CheckpointSnapshot snapshot, int maxRetainedSnapshots) throws IOException {
        Objects.requireNonNull(checkpointDir, "checkpointDir");
        Objects.requireNonNull(snapshot, "snapshot");
        if (maxRetainedSnapshots < 1) {
            throw new IllegalArgumentException("maxRetainedSnapshots must be >= 1");
        }
        Files.createDirectories(checkpointDir);

        Path tmpPath = checkpointDir.resolve(formatTempName(snapshot.generation()));
        Path finalPath = checkpointDir.resolve(formatSnapshotName(snapshot.generation()));
        ByteBuffer encoded = codec.encode(snapshot);

        try {
            writeAndForce(tmpPath, encoded);
            AtomicFileRenamer.rename(tmpPath, finalPath);
        } catch (IOException | RuntimeException e) {
            deleteQuietly(tmpPath);
            throw e;
        }

        pruneOldSnapshots(checkpointDir, maxRetainedSnapshots);
        return finalPath;
    }

    public Optional<CheckpointSnapshot> loadLatestValid(Path checkpointDir) throws IOException {
        Objects.requireNonNull(checkpointDir, "checkpointDir");
        if (!Files.isDirectory(checkpointDir)) {
            return Optional.empty();
        }
        cleanupTempFiles(checkpointDir);

        for (SnapshotFile candidate : listSnapshotsDescending(checkpointDir)) {
            Optional<CheckpointSnapshot> decoded = tryDecode(candidate);
            if (decoded.isPresent()) {
                return decoded;
            }
        }
        return Optional.empty();
    }

    private Optional<CheckpointSnapshot> tryDecode(SnapshotFile candidate) {
        try {
            byte[] bytes = Files.readAllBytes(candidate.path());
            return Optional.of(codec.decode(ByteBuffer.wrap(bytes), candidate.generation()));
        } catch (IOException | CodecException | IllegalArgumentException e) {
            log.warn("Ignoring corrupt or unreadable checkpoint '{}': {}", candidate.path(), e.getMessage());
            return Optional.empty();
        }
    }

    private static void writeAndForce(Path tmpPath, ByteBuffer data) throws IOException {
        try (FileChannel channel = FileChannel.open(tmpPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            while (data.hasRemaining()) {
                channel.write(data);
            }
            channel.force(true);
        }
    }

    private static void pruneOldSnapshots(Path checkpointDir, int maxRetained) throws IOException {
        List<SnapshotFile> snapshots = listSnapshotsDescending(checkpointDir);
        for (int i = maxRetained; i < snapshots.size(); i++) {
            Files.deleteIfExists(snapshots.get(i).path());
        }
    }

    private static void cleanupTempFiles(Path checkpointDir) throws IOException {
        try (Stream<Path> stream = Files.list(checkpointDir)) {
            for (Path path : stream.toList()) {
                if (path.getFileName().toString().endsWith(TMP_SUFFIX)) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    private static List<SnapshotFile> listSnapshotsDescending(Path checkpointDir) throws IOException {
        try (Stream<Path> stream = Files.list(checkpointDir)) {
            return stream
                    .filter(Files::isRegularFile)
                    .map(CheckpointStore::parseSnapshotFile)
                    .flatMap(Optional::stream)
                    .sorted(Comparator.comparingLong(SnapshotFile::generation).reversed())
                    .toList();
        }
    }

    private static Optional<SnapshotFile> parseSnapshotFile(Path path) {
        String name = path.getFileName().toString();
        OptionalLong gen = parseGeneration(name);
        return gen.isPresent() ? Optional.of(new SnapshotFile(gen.getAsLong(), path)) : Optional.empty();
    }

    private static OptionalLong parseGeneration(String name) {
        if (!name.startsWith(PREFIX) || !name.endsWith(SNAPSHOT_SUFFIX)) {
            return OptionalLong.empty();
        }
        String stem = name.substring(PREFIX.length(), name.length() - SNAPSHOT_SUFFIX.length());
        if (stem.isEmpty()) {
            return OptionalLong.empty();
        }
        for (int i = 0; i < stem.length(); i++) {
            if (!Character.isDigit(stem.charAt(i))) {
                return OptionalLong.empty();
            }
        }
        try {
            long gen = Long.parseLong(stem);
            return gen >= 1L ? OptionalLong.of(gen) : OptionalLong.empty();
        } catch (NumberFormatException e) {
            return OptionalLong.empty();
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
        }
    }
}
