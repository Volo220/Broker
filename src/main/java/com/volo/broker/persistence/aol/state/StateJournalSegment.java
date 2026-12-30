package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.io.AolFile;
import com.volo.broker.persistence.aol.io.AolFileFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Represents a single state journal segment file ({@code %020d.state}).
 */
public final class StateJournalSegment implements Closeable {

    private static final int SCAN_BUFFER_BYTES = 64 * 1024 - (64 * 1024 % StateRecordCodec.RECORD_SIZE);

    private final long baseStateSeq;
    private final Path path;
    private final AolFile file;
    private long lastStateSeq;
    private boolean sealed;

    private StateJournalSegment(long baseStateSeq, Path path, AolFile file, boolean sealed) {
        this.baseStateSeq = baseStateSeq;
        this.path = path;
        this.file = file;
        this.sealed = sealed;
        this.lastStateSeq = baseStateSeq - 1L;
    }

    public static String formatFileName(long baseStateSeq) {
        return "%020d.state".formatted(baseStateSeq);
    }

    public static StateJournalSegment create(Path stateDir, long baseStateSeq) throws IOException {
        return create(stateDir, baseStateSeq, AolFileFactory.SYSTEM);
    }

    public static StateJournalSegment create(Path stateDir, long baseStateSeq, AolFileFactory fileFactory)
            throws IOException {
        Objects.requireNonNull(fileFactory, "fileFactory");
        Path segmentPath = stateDir.resolve(formatFileName(baseStateSeq));
        AolFile channel = fileFactory.createNew(segmentPath);
        try {
            StateSegmentHeader header = new StateSegmentHeader(
                    StateSegmentHeader.CURRENT_VERSION, (short) 0, baseStateSeq, System.currentTimeMillis());
            channel.write(header.encode());
            channel.force();
            return new StateJournalSegment(baseStateSeq, segmentPath, channel, false);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    public static StateJournalSegment openExisting(Path path, long expectedBaseStateSeq, boolean sealed)
            throws IOException {
        return openExisting(path, expectedBaseStateSeq, sealed, AolFileFactory.SYSTEM);
    }

    public static StateJournalSegment openExisting(
            Path path, long expectedBaseStateSeq, boolean sealed, AolFileFactory fileFactory
    ) throws IOException {
        Objects.requireNonNull(fileFactory, "fileFactory");
        AolFile channel = fileFactory.openExisting(path);
        try {
            if (channel.size() < StateSegmentHeader.SIZE) {
                throw new CodecException("State segment %s is smaller than header size %d"
                        .formatted(path, StateSegmentHeader.SIZE));
            }
            StateSegmentHeader header = StateSegmentHeader.decode(channel.read(0, StateSegmentHeader.SIZE));
            if (header.baseStateSeq() != expectedBaseStateSeq) {
                throw new CodecException("State segment %s header baseStateSeq=%d does not match filename seq=%d"
                        .formatted(path, header.baseStateSeq(), expectedBaseStateSeq));
            }
            return new StateJournalSegment(expectedBaseStateSeq, path, channel, sealed);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    public long append(ByteBuffer encodedRecord, long stateSeq) throws IOException {
        if (sealed) {
            throw new IllegalStateException("Cannot append to sealed state segment: " + path);
        }
        long pos = file.write(encodedRecord);
        if (stateSeq > lastStateSeq) {
            lastStateSeq = stateSeq;
        }
        return pos;
    }

    public void scanRecords(StateRecordCodec codec, Consumer<StateRecord> visitor) throws IOException {
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(visitor, "visitor");

        long pos = StateSegmentHeader.SIZE;
        long fileSize = file.size();
        ByteBuffer buffer = ByteBuffer.allocate(SCAN_BUFFER_BYTES);

        while (pos + StateRecordCodec.RECORD_SIZE <= fileSize) {
            long remaining = fileSize - pos;
            int chunk = (int) Math.min(buffer.capacity(), remaining);
            chunk -= chunk % StateRecordCodec.RECORD_SIZE;
            if (chunk < StateRecordCodec.RECORD_SIZE) {
                break;
            }
            buffer.clear().limit(chunk);
            file.read(pos, buffer);
            buffer.flip();

            while (buffer.remaining() >= StateRecordCodec.RECORD_SIZE) {
                StateRecord record = codec.decode(buffer);
                updateLastStateSeq(record.stateSeq());
                visitor.accept(record);
            }
            pos += chunk;
        }
    }

    public void updateLastStateSeq(long stateSeq) {
        if (stateSeq > lastStateSeq) {
            lastStateSeq = stateSeq;
        }
    }

    public void seal() {
        this.sealed = true;
    }

    public boolean isSealed() {
        return sealed;
    }

    public long baseStateSeq() {
        return baseStateSeq;
    }

    public long lastStateSeq() {
        return lastStateSeq;
    }

    public long size() {
        return file.size();
    }

    public Path path() {
        return path;
    }

    public AolFile file() {
        return file;
    }

    @Override
    public void close() throws IOException {
        file.close();
    }
}
