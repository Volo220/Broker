package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.io.AolFile;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Validates the tail of an active state journal segment and determines the safe truncation point.
 */
public final class StateTailValidator {

    private final StateRecordCodec codec;

    public StateTailValidator(StateRecordCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
    }

    public record ValidationResult(
            long lastValidPosition,
            long lastStateSeq,
            int recordsFound,
            boolean truncationNeeded
    ) {}

    public ValidationResult validate(AolFile file, long startPosition, long expectedMinStateSeq) throws IOException {
        Objects.requireNonNull(file, "file must not be null");
        long fileSize = file.size();
        long scanPos = startPosition;
        long lastValidPos = startPosition;
        long lastStateSeq = expectedMinStateSeq - 1L;
        long nextExpectedMinSeq = expectedMinStateSeq;
        int recordsFound = 0;

        ByteBuffer frameBuf = ByteBuffer.allocate(StateRecordCodec.RECORD_SIZE);
        while (scanPos + StateRecordCodec.RECORD_SIZE <= fileSize) {
            frameBuf.clear();
            file.read(scanPos, frameBuf);
            frameBuf.flip();

            StateRecord record;
            try {
                record = codec.decode(frameBuf);
            } catch (CodecException e) {
                break;
            }

            if (record.stateSeq() < nextExpectedMinSeq) {
                break;
            }

            lastStateSeq = record.stateSeq();
            nextExpectedMinSeq = lastStateSeq + 1L;
            scanPos += StateRecordCodec.RECORD_SIZE;
            lastValidPos = scanPos;
            recordsFound++;
        }

        boolean truncationNeeded = lastValidPos < fileSize;
        return new ValidationResult(lastValidPos, lastStateSeq, recordsFound, truncationNeeded);
    }
}
