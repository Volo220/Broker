package com.volo.broker.config;

import com.volo.broker.buffer.BoundedByteArrayPool;
import com.volo.broker.buffer.ByteArrayPool;
import com.volo.broker.buffer.HeapPayloadAllocator;
import com.volo.broker.buffer.NettyPayloadAllocator;
import com.volo.broker.buffer.PayloadAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(PayloadMemoryProperties.class)
public class PayloadConfig {

    private static final Logger log = LoggerFactory.getLogger(PayloadConfig.class);

    @Bean
    @ConditionalOnMissingBean
    public ByteArrayPool payloadScratchPool() {
        return new BoundedByteArrayPool(NettyPayloadAllocator.DEFAULT_INBOUND_SCRATCH_BYTES, BoundedByteArrayPool.defaultCapacity());
    }

    @Bean
    @ConditionalOnMissingBean
    public PayloadAllocator payloadAllocator(PayloadMemoryProperties properties, ByteArrayPool payloadScratchPool) {
        if (properties.mode() == PayloadMemoryProperties.PayloadMode.POOLED_DIRECT) {
            log.info("Configured payload memory: mode=POOLED_DIRECT, inlineThresholdBytes={}, scratchPool={}x{}, allocator=NettyPayloadAllocator",
                    properties.inlineThresholdBytes(), payloadScratchPool.capacity(), payloadScratchPool.bufferSizeBytes());
            return new NettyPayloadAllocator(properties.inlineThresholdBytes(), payloadScratchPool);
        }
        log.info("Configured payload memory: mode=HEAP, inlineThresholdBytes={}, allocator=HeapPayloadAllocator",
                properties.inlineThresholdBytes());
        return new HeapPayloadAllocator();
    }
}
