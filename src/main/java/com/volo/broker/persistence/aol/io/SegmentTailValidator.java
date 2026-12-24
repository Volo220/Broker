package com.volo.broker.persistence.aol.io;

import com.volo.broker.persistence.aol.codec.CodecException;
import com.volo.broker.persistence.aol.codec.DataRecordCodec;

import java.io.IOException;

/**
 * Scans the tail of an active data segment to find the last complete,
 * CRC-valid record and reports the truncation point.
 *
 */
public final class SegmentTailValidator {

    /** Byte size of the {@code recordLength} field at the start of every record. */
    private static final int RECORD_LENGTH_FIELD_SIZE = Integer.BYTES; // 4

    /** Minimum plausible record length: fixed body (39) + crc (4). */
    private static final int MINIMUM_RECORD_LENGTH =
            DataRecordCodec.FIXED_BODY_SIZE + Integer.BYTES; // 43

    private final DataRecordCodec codec;

    public SegmentTailValidator(DataRecordCodec codec) {
        if (codec == null) throw new NullPointerException("codec must not be null");
        this.codec = codec;
    }

    // ------------------------------------------------------------------ public API

    /**
     * Result of a tail-validation scan.
     *
     * @param lastValidPosition byte offset immediately after the last valid, complete record.
     * @param recordsFound      total number of valid records found during the scan
     * @param truncationNeeded  {@code true} if the file contains bytes beyond
     *                          {@code lastValidPosition} (i.e. a partial record was detected)
     */
    public record ValidationResult(
            long lastValidPosition,
            int  recordsFound,
            boolean truncationNeeded
    ) {}

    /**
     * Scans {@code file} from the beginning, walking through records one-by-one.
     * Returns the position of the last byte after the last fully valid record.
     *
     * @param file the segment file to validate;
     * @return validation result describing the truncation point and record count
     * @throws IOException if reading the file fails for reasons other than a corrupt record
     */
    public ValidationResult validate(AolFile file) throws IOException {
        return validate(file, 0L);
    }

    /**
     * Scans {@code file} starting at {@code startPosition}, walking through records one-by-one.
     * Uses streaming decoding to avoid copying large payloads onto the JVM heap.
     */
    public ValidationResult validate(AolFile file, long startPosition) throws IOException {
        long fileSize          = file.size();
        long scanPosition      = startPosition;
        long lastValidPosition = startPosition;
        int  recordsFound      = 0;

        while (scanPosition + RECORD_LENGTH_FIELD_SIZE <= fileSize) {
            int recordLength = file.read(scanPosition, RECORD_LENGTH_FIELD_SIZE).getInt();
            if (recordLength < MINIMUM_RECORD_LENGTH) {
                break;
            }

            long recordEnd = scanPosition + RECORD_LENGTH_FIELD_SIZE + recordLength;
            if (recordEnd > fileSize) {
                break;
            }

            try {
                var decoded = codec.decode(file, scanPosition, recordLength);
                decoded.message().getPayload().release();
                lastValidPosition = recordEnd;
                recordsFound++;
                scanPosition = recordEnd;
            } catch (CodecException e) {
                break;
            }
        }

        boolean truncationNeeded = lastValidPosition < fileSize;
        return new ValidationResult(lastValidPosition, recordsFound, truncationNeeded);
    }
}
