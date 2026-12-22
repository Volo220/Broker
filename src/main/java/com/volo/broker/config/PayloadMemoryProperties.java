package com.volo.broker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration properties for payload memory management.
 */
@ConfigurationProperties(prefix = "broker.memory.payload")
public record PayloadMemoryProperties(
        @DefaultValue("HEAP") PayloadMode mode,
        @DefaultValue("256") int inlineThresholdBytes
) {
    public enum PayloadMode {
        HEAP,
        POOLED_DIRECT
    }

    public PayloadMemoryProperties {
        if (mode == null) mode = PayloadMode.HEAP;
        if (inlineThresholdBytes < 0) inlineThresholdBytes = 256;
    }
}
