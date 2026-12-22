package com.volo.broker.transport.grpc;

import com.volo.broker.buffer.NettyLeakExtension;
import com.volo.broker.buffer.NettyPayloadAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "broker.memory.payload.mode=POOLED_DIRECT",
        "spring.grpc.server.port=0",
        "broker.memory-sampler.enabled=false"
})
@ExtendWith(NettyLeakExtension.class)
class OffHeapEndToEndTest extends AbstractBrokerEndToEndTest {

    @Test
    void activeAllocator_shouldBeNettyPayloadAllocator() {
        assertThat(payloadAllocator).isInstanceOf(NettyPayloadAllocator.class);
    }
}
