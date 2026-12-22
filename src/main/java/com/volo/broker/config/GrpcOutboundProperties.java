package com.volo.broker.config;

import com.volo.broker.buffer.BoundedByteArrayPool;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration properties for outbound gRPC delivery frame transport and transfer buffer pools.
 */
@ConfigurationProperties(prefix = "broker.transport.grpc.outbound")
public record GrpcOutboundProperties(
        @DefaultValue("65536") int largePayloadThresholdBytes,
        @DefaultValue TransferBuffer transferBuffer,
        @DefaultValue LargeTransferBuffer largeTransferBuffer
) {
    public static final int DEFAULT_LARGE_PAYLOAD_THRESHOLD_BYTES = 64 * 1024;
    public static final int DEFAULT_LARGE_TRANSFER_BUFFER_BYTES = 512 * 1024;

    public record TransferBuffer(
            @DefaultValue("65536") int bufferSizeBytes,
            @DefaultValue("0") int maxBuffers
    ) {
        public TransferBuffer {
            if (bufferSizeBytes <= 0) {
                bufferSizeBytes = BoundedByteArrayPool.DEFAULT_BUFFER_SIZE_BYTES;
            }
            if (maxBuffers < 0) {
                maxBuffers = 0;
            }
        }
    }

    public record LargeTransferBuffer(
            @DefaultValue("524288") int bufferSizeBytes,
            @DefaultValue("0") int maxBuffers
    ) {
        public LargeTransferBuffer {
            if (bufferSizeBytes <= 0) {
                bufferSizeBytes = DEFAULT_LARGE_TRANSFER_BUFFER_BYTES;
            }
            if (maxBuffers < 0) {
                maxBuffers = 0;
            }
        }
    }

    public GrpcOutboundProperties {
        if (largePayloadThresholdBytes <= 0) {
            largePayloadThresholdBytes = DEFAULT_LARGE_PAYLOAD_THRESHOLD_BYTES;
        }
        if (transferBuffer == null) {
            transferBuffer = new TransferBuffer(
                    BoundedByteArrayPool.DEFAULT_BUFFER_SIZE_BYTES,
                    0
            );
        }
        if (largeTransferBuffer == null) {
            largeTransferBuffer = new LargeTransferBuffer(
                    DEFAULT_LARGE_TRANSFER_BUFFER_BYTES,
                    0
            );
        }
    }
}
