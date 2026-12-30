package com.volo.broker.config;

import java.io.IOException;
import java.nio.file.Path;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.persistence.AolMessageStore;
import com.volo.broker.persistence.FileQueueMetadataStore;
import com.volo.broker.persistence.MessageStore;
import com.volo.broker.persistence.QueueMetadataStore;
import com.volo.broker.persistence.aol.api.MessageLogStorage;
import com.volo.broker.persistence.aol.checkpoint.AolCheckpointTask;
import com.volo.broker.persistence.aol.checkpoint.CheckpointPolicy;
import com.volo.broker.persistence.aol.engine.BatchConfig;
import com.volo.broker.persistence.aol.engine.FsyncMode;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.metadata.QueueStorageRegistry;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateJournalRolloverPolicy;
import com.volo.broker.persistence.aol.store.AolMessageLogStorage;
import com.volo.broker.persistence.aol.store.AolStorageOptions;

@Configuration 
public class PersistenceConfig {

    @Value("${broker.aol.base-dir:data/aol}")
    private Path baseDir;

    @Value("${broker.aol.sync-ack:false}")
    private boolean syncAck;

    @Value("${broker.aol.max-batch-size:256}")
    private int batchSize;

    @Value("${broker.aol.linger-micros:1500}")
    private long lingerMicros;

    @Value("${broker.aol.ack-batch-size:512}")
    private int ackBatchSize;

    @Value("${broker.aol.ack-linger-micros:4000}")
    private long ackLingerMicros;

    @Value("${broker.aol.segment-target-bytes:268435456}")
    private long segmentTargetBytes;

    @Value("${broker.aol.max-message-bytes:67108864}")
    private int maxMessageBytes;

    @Value("${broker.aol.state-segment-target-bytes:16777216}")
    private long stateSegmentTargetBytes;

    @Value("${broker.aol.index-interval-records:64}")
    private int indexIntervalRecords;

    @Value("${broker.aol.checkpoint-state-bytes-threshold:67108864}")
    private long checkpointStateBytesThreshold;

    @Value("${broker.aol.checkpoint-interval-ms:300000}")
    private long checkpointIntervalMs;

    @Value("${broker.aol.checkpoint-max-retained:2}")
    private int checkpointMaxRetained;

    @Value("${broker.aol.checkpoint-check-period-seconds:30}")
    private long checkpointCheckPeriodSeconds;

    @Bean
    public CheckpointPolicy checkpointPolicy() {
        return new CheckpointPolicy(
                checkpointStateBytesThreshold,
                checkpointIntervalMs,
                checkpointMaxRetained,
                checkpointCheckPeriodSeconds,
                false
        );
    }

    @Bean
    public SparseIndexPolicy sparseIndexPolicy() {
        return new SparseIndexPolicy(indexIntervalRecords);
    }

    @Bean
    public SegmentRolloverPolicy segmentRolloverPolicy() {
        return new SegmentRolloverPolicy(segmentTargetBytes, maxMessageBytes);
    }

    @Bean
    public StateJournalRolloverPolicy stateJournalRolloverPolicy() {
        return new StateJournalRolloverPolicy(stateSegmentTargetBytes);
    }

    @Bean
    public BatchConfig batchConfig() {
        return new BatchConfig(batchSize, lingerMicros);
    }

    @Bean
    public BatchConfig ackBatchConfig() {
        return new BatchConfig(ackBatchSize, ackLingerMicros);
    }

    @Bean
    public QueueStorageRegistry queueStorageRegistry() {
        return new QueueStorageRegistry(baseDir);
    }

    @Bean
    public QueueMetadataStore queueMetadataStore(QueueStorageRegistry registry) {
        return new FileQueueMetadataStore(registry);
    }

    @Bean(destroyMethod = "close")
    public MessageLogStorage messageLogStorage(
            QueueStorageRegistry registry,
            @Qualifier("batchConfig") BatchConfig batchConfig,
            @Qualifier("ackBatchConfig") BatchConfig ackBatchConfig,
            SegmentRolloverPolicy rolloverPolicy,
            StateJournalRolloverPolicy stateRolloverPolicy,
            SparseIndexPolicy sparseIndexPolicy,
            CheckpointPolicy checkpointPolicy,
            PayloadAllocator payloadAllocator
    ) throws IOException {
        AolStorageOptions options = new AolStorageOptions(
                syncAck, batchConfig, ackBatchConfig, FsyncMode.PARALLEL,
                rolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
        return new AolMessageLogStorage(registry, options);
    }

    @Bean
    public AolCheckpointTask aolCheckpointTask(MessageLogStorage messageLogStorage, CheckpointPolicy checkpointPolicy) {
        return new AolCheckpointTask(messageLogStorage, checkpointPolicy);
    }

    @Bean(destroyMethod = "close")
    public MessageStore messageStore(MessageLogStorage messageLogStorage, QueueMetadataStore queueMetadataStore) {
        return new AolMessageStore(messageLogStorage, queueMetadataStore);
    }
}
