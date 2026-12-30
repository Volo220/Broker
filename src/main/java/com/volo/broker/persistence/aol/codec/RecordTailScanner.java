package com.volo.broker.persistence.aol.codec;

import com.volo.broker.persistence.aol.io.AolFile;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

/**
 * Sequential frame tail scanner stopping cleanly at EOF, partial trailing bytes, or {@link CodecException}.
 */
public final class RecordTailScanner {

    public record FrameStep(long nextPosition, long sequence) {
        public FrameStep {
            if (nextPosition < 0) {
                throw new IllegalArgumentException("nextPosition must be >= 0");
            }
        }
    }

    public record TailScanResult(
            long lastValidPosition,
            long lastSequence,
            int recordsFound,
            boolean truncationNeeded
    ) {}

    @FunctionalInterface
    public interface TailFrameReader {
        Optional<FrameStep> tryReadNext(AolFile file, long position, long fileSize, long lastSequence)
                throws IOException;
    }

    private RecordTailScanner() {}

    public static TailScanResult scan(
            AolFile file,
            long startPosition,
            long initialSequence,
            TailFrameReader frameReader
    ) throws IOException {
        Objects.requireNonNull(file, "file must not be null");
        Objects.requireNonNull(frameReader, "frameReader must not be null");
        long fileSize = file.size();
        if (startPosition < 0 || startPosition > fileSize) {
            throw new IllegalArgumentException(
                    "startPosition %d out of range [0..%d]".formatted(startPosition, fileSize));
        }

        long scanPos = startPosition;
        long lastSequence = initialSequence;
        int recordsFound = 0;

        while (scanPos < fileSize) {
            Optional<FrameStep> step = readStepSafely(file, scanPos, fileSize, lastSequence, frameReader);
            if (step.isEmpty()) {
                break;
            }
            FrameStep valid = step.get();
            if (valid.nextPosition() <= scanPos || valid.nextPosition() > fileSize) {
                break;
            }
            scanPos = valid.nextPosition();
            lastSequence = valid.sequence();
            recordsFound++;
        }

        return new TailScanResult(scanPos, lastSequence, recordsFound, scanPos < fileSize);
    }

    private static Optional<FrameStep> readStepSafely(
            AolFile file,
            long scanPos,
            long fileSize,
            long lastSequence,
            TailFrameReader reader
    ) throws IOException {
        try {
            return reader.tryReadNext(file, scanPos, fileSize, lastSequence);
        } catch (CodecException e) {
            return Optional.empty();
        }
    }
}
