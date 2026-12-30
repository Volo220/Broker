package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.RecordTailScanner;
import com.volo.broker.persistence.aol.codec.RecordTailScanner.FrameStep;
import com.volo.broker.persistence.aol.codec.RecordTailScanner.TailScanResult;
import com.volo.broker.persistence.aol.io.AolFile;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;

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
        ByteBuffer frameBuf = ByteBuffer.allocate(StateRecordCodec.RECORD_SIZE);
        TailScanResult scan = RecordTailScanner.scan(
                file,
                startPosition,
                expectedMinStateSeq - 1L,
                (f, pos, fileSize, lastSeq) -> tryReadStateFrame(f, pos, fileSize, lastSeq, frameBuf));
        return new ValidationResult(
                scan.lastValidPosition(),
                scan.lastSequence(),
                scan.recordsFound(),
                scan.truncationNeeded());
    }

    private Optional<FrameStep> tryReadStateFrame(
            AolFile file,
            long position,
            long fileSize,
            long lastSequence,
            ByteBuffer frameBuf
    ) throws IOException {
        if (position + StateRecordCodec.RECORD_SIZE > fileSize) {
            return Optional.empty();
        }
        frameBuf.clear();
        file.read(position, frameBuf);
        frameBuf.flip();

        StateRecord record = codec.decode(frameBuf);
        if (record.stateSeq() < lastSequence + 1L) {
            return Optional.empty();
        }
        return Optional.of(new FrameStep(position + StateRecordCodec.RECORD_SIZE, record.stateSeq()));
    }
}
