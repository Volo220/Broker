package com.volo.broker.persistence.aol.io;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;


public final class AolFileChannel implements AolFile {

    private final Path filePath;
    private final FileChannel channel;

    private volatile long writePosition;


    /**
     * Creates and opens a brand-new, empty segment file.
     * Fails if the file already exists.
     *
     * @param path destination path; parent directory must exist
     * @return an open, empty {@code FileChannelSegmentFile}
     * @throws IOException if the file already exists or cannot be created
     */
    public static AolFileChannel createNew(Path path) throws IOException {
        return new AolFileChannel(path,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);
    }

    /**
     * Opens an existing segment file for both reading and appending.
     * The internal write position is initialized to the current file size,
     * so subsequent writes will append after existing content.
     *
     * @param path path to an existing segment file
     * @return an open {@code FileChannelSegmentFile} positioned at end-of-file
     * @throws IOException if the file does not exist or cannot be opened
     */
    public static AolFileChannel openExisting(Path path) throws IOException {
        return new AolFileChannel(path,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);
    }


    private AolFileChannel(Path path, OpenOption... options) throws IOException {
        this.filePath = path;
        this.channel = FileChannel.open(path, options);
        this.writePosition = channel.size(); // 0 for new files; EOF for existing ones
        this.channel.position(this.writePosition);
    }


    @Override
    public long write(ByteBuffer data) throws IOException {
        if (!data.hasRemaining()) {
            throw new IllegalArgumentException("data buffer has no remaining bytes");
        }

        long startPosition = writePosition;
        long currentPos    = writePosition;

        while (data.hasRemaining()) {
            int written = channel.write(data, currentPos);
            currentPos += written;
        }

        writePosition = currentPos;
        return startPosition;
    }

    @Override
    public long write(ByteBuffer[] srcs) throws IOException {
        long totalRemaining = 0;
        for (ByteBuffer src : srcs) {
            totalRemaining += src.remaining();
        }
        if (totalRemaining <= 0) {
            throw new IllegalArgumentException("source buffers have no remaining bytes");
        }

        long startPosition = writePosition;
        channel.position(startPosition);
        long writtenTotal = 0;
        while (writtenTotal < totalRemaining) {
            writtenTotal += channel.write(srcs);
        }
        writePosition = startPosition + writtenTotal;
        return startPosition;
    }

   
    @Override
    public ByteBuffer read(long position, int length) throws IOException {
        if (length <= 0) {
            throw new IllegalArgumentException("length must be > 0, got: " + length);
        }
        ByteBuffer buf = ByteBuffer.allocate(length);
        read(position, buf);
        buf.flip();
        return buf;
    }

    @Override
    public void read(long position, ByteBuffer dst) throws IOException {
        if (position < 0) {
            throw new IllegalArgumentException("position must be >= 0, got: " + position);
        }
        int requested = dst.remaining();
        long readPos = position;

        while (dst.hasRemaining()) {
            int read = channel.read(dst, readPos);
            if (read == -1) {
                throw new EOFException(
                        "Unexpected end of file in %s at position %d (requested %d bytes, got %d)"
                                .formatted(filePath, position, requested, requested - dst.remaining()));
            }
            readPos += read;
        }
    }

 
    @Override
    public long size() {
        return writePosition;
    }

  
    @Override
    public void force() throws IOException {
        channel.force(false);
    }

    
    @Override
    public void truncate(long newSize) throws IOException {
        if (newSize < 0) {
            throw new IllegalArgumentException("newSize must be >= 0, got: " + newSize);
        }
        channel.truncate(newSize);
        writePosition = newSize;
    }

    @Override
    public Path path() {
        return filePath;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }


    @Override
    public String toString() {
        return "FileChannelSegmentFile{path=%s, writePosition=%d}".formatted(filePath, writePosition);
    }
}
