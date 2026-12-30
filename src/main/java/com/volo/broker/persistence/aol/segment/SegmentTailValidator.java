package com.volo.broker.persistence.aol.segment;

import com.volo.broker.persistence.aol.codec.DataRecordCodec;
import com.volo.broker.persistence.aol.codec.RecordTailScanner;
import com.volo.broker.persistence.aol.codec.RecordTailScanner.FrameStep;
import com.volo.broker.persistence.aol.codec.RecordTailScanner.TailScanResult;
import com.volo.broker.persistence.aol.io.AolFile;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

/**
 * Scans the tail of an active data segment to find the last complete,
 * CRC-valid record and reports the truncation point.
 */
public final class SegmentTailValidator {

    private static final int RECORD_LENGTH_FIELD_SIZE = Integer.BYTES;
    private static final int MINIMUM_RECORD_LENGTH = DataRecordCodec.FIXED_BODY_SIZE + Integer.BYTES;

    private final DataRecordCodec codec;

    public SegmentTailValidator(DataRecordCodec codec) {
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
    }

    public record ValidationResult(
            long lastValidPosition,
            int recordsFound,
            boolean truncationNeeded
    ) {}

    public ValidationResult validate(AolFile file) throws IOException {
        return validate(file, 0L);
    }

    public ValidationResult validate(AolFile file, long startPosition) throws IOException {
        TailScanResult scan = RecordTailScanner.scan(file, startPosition, -1L, this::tryReadDataFrame);
        return new ValidationResult(scan.lastValidPosition(), scan.recordsFound(), scan.truncationNeeded());
    }

    private Optional<FrameStep> tryReadDataFrame(
            AolFile file,
            long position,
            long fileSize,
            long lastSequence
    ) throws IOException {
        if (position + RECORD_LENGTH_FIELD_SIZE > fileSize) {
            return Optional.empty();
        }
        int recordLength = file.read(position, RECORD_LENGTH_FIELD_SIZE).getInt();
        if (recordLength < MINIMUM_RECORD_LENGTH) {
            return Optional.empty();
        }
        long recordEnd = position + RECORD_LENGTH_FIELD_SIZE + recordLength;
        if (recordEnd > fileSize) {
            return Optional.empty();
        }
        var decoded = codec.decode(file, position, recordLength);
        decoded.message().getPayload().release();
        return Optional.of(new FrameStep(recordEnd, decoded.queueOffset()));
    }
}
