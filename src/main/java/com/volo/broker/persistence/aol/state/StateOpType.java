package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.codec.CodecException;

/**
 * Terminal state transition recorded in the per-queue state journal.
 */
public enum StateOpType {
    ACK((byte) 1),
    DROP((byte) 2);

    private final byte code;

    StateOpType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static StateOpType fromCode(byte code) {
        return switch (code) {
            case 1 -> ACK;
            case 2 -> DROP;
            default -> throw new CodecException("Unknown StateOpType code: " + Byte.toUnsignedInt(code));
        };
    }
}
