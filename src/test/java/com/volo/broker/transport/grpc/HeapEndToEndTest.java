package com.volo.broker.transport.grpc;

import com.volo.broker.buffer.HeapPayloadAllocator;
import com.volo.broker.buffer.NettyLeakExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "broker.memory.payload.mode=HEAP",
        "spring.grpc.server.port=0",
        "broker.memory-sampler.enabled=false"
})
@ExtendWith(NettyLeakExtension.class)
class HeapEndToEndTest extends AbstractBrokerEndToEndTest {

    @Test
    void activeAllocator_shouldBeHeapPayloadAllocator() {
        assertThat(payloadAllocator).isInstanceOf(HeapPayloadAllocator.class);
    }
}
