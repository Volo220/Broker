package com.volo.broker.config;

import com.volo.broker.buffer.BoundedByteArrayPool;
import com.volo.broker.buffer.ByteArrayPool;
import com.volo.broker.transport.grpc.codec.outbound.ConsumerResponseMarshaller;
import com.volo.broker.transport.grpc.codec.outbound.DeliveryFrameLayoutCalculator;
import com.volo.broker.transport.grpc.codec.outbound.DeliveryFramePrefixEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(GrpcOutboundProperties.class)
public class GrpcOutboundConfig {

    private static final Logger log = LoggerFactory.getLogger(GrpcOutboundConfig.class);

    @Bean
    @ConditionalOnMissingBean
    public ConsumerResponseMarshaller consumerResponseMarshaller(
            GrpcOutboundProperties properties,
            DeliveryFrameLayoutCalculator layoutCalculator,
            DeliveryFramePrefixEncoder prefixEncoder
    ) {
        GrpcOutboundProperties.TransferBuffer smallCfg = properties.transferBuffer();
        GrpcOutboundProperties.LargeTransferBuffer largeCfg = properties.largeTransferBuffer();
        ByteArrayPool smallPool =
                new BoundedByteArrayPool(smallCfg.bufferSizeBytes(), smallCfg.maxBuffers());
        ByteArrayPool largePool =
                new BoundedByteArrayPool(largeCfg.bufferSizeBytes(), largeCfg.maxBuffers());
        int threshold = properties.largePayloadThresholdBytes();
        log.info("Configured outbound gRPC delivery encoding: largePayloadThresholdBytes={}, smallPool={}x{}, largePool={}x{}",
                threshold, smallPool.capacity(), smallPool.bufferSizeBytes(),
                largePool.capacity(), largePool.bufferSizeBytes());
        return new ConsumerResponseMarshaller(layoutCalculator, prefixEncoder, smallPool, largePool, threshold);
    }
}
