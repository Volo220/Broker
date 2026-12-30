package com.volo.broker.persistence.aol.store;

import com.volo.broker.buffer.HeapPayloadAllocator;
import com.volo.broker.buffer.PayloadAllocator;
import com.volo.broker.persistence.aol.checkpoint.CheckpointPolicy;
import com.volo.broker.persistence.aol.engine.BatchConfig;
import com.volo.broker.persistence.aol.engine.FsyncMode;
import com.volo.broker.persistence.aol.index.SparseIndexPolicy;
import com.volo.broker.persistence.aol.segment.SegmentRolloverPolicy;
import com.volo.broker.persistence.aol.state.StateJournalRolloverPolicy;

/**
 * Immutable configuration bundle for {@link AolMessageLogStorage}.
 */
public record AolStorageOptions(
        boolean syncAck,
        BatchConfig dataBatchConfig,
        BatchConfig ackBatchConfig,
        FsyncMode fsyncMode,
        SegmentRolloverPolicy dataRolloverPolicy,
        StateJournalRolloverPolicy stateRolloverPolicy,
        PayloadAllocator payloadAllocator,
        SparseIndexPolicy sparseIndexPolicy,
        CheckpointPolicy checkpointPolicy
) {
    public AolStorageOptions(
            boolean syncAck,
            BatchConfig dataBatchConfig,
            BatchConfig ackBatchConfig,
            FsyncMode fsyncMode,
            SegmentRolloverPolicy dataRolloverPolicy,
            StateJournalRolloverPolicy stateRolloverPolicy,
            PayloadAllocator payloadAllocator,
            SparseIndexPolicy sparseIndexPolicy
    ) {
        this(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode, dataRolloverPolicy,
                stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, CheckpointPolicy.DEFAULT);
    }

    public AolStorageOptions {
        dataBatchConfig = dataBatchConfig != null ? dataBatchConfig : BatchConfig.DEFAULT_DATA;
        ackBatchConfig = ackBatchConfig != null ? ackBatchConfig : BatchConfig.DEFAULT_ACK;
        fsyncMode = fsyncMode != null ? fsyncMode : FsyncMode.PARALLEL;
        dataRolloverPolicy = dataRolloverPolicy != null ? dataRolloverPolicy : SegmentRolloverPolicy.DEFAULT;
        stateRolloverPolicy = stateRolloverPolicy != null ? stateRolloverPolicy : StateJournalRolloverPolicy.DEFAULT;
        payloadAllocator = payloadAllocator != null ? payloadAllocator : new HeapPayloadAllocator();
        sparseIndexPolicy = sparseIndexPolicy != null ? sparseIndexPolicy : SparseIndexPolicy.DEFAULT;
        checkpointPolicy = checkpointPolicy != null ? checkpointPolicy : CheckpointPolicy.DEFAULT;
    }

    public static AolStorageOptions defaults() {
        return new AolStorageOptions(false, null, null, null, null, null, null, null, null);
    }

    public AolStorageOptions withSyncAck(boolean syncAck) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withFsyncMode(FsyncMode fsyncMode) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withBatchConfigs(BatchConfig dataBatchConfig, BatchConfig ackBatchConfig) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withDataRolloverPolicy(SegmentRolloverPolicy dataRolloverPolicy) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withStateRolloverPolicy(StateJournalRolloverPolicy stateRolloverPolicy) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withPayloadAllocator(PayloadAllocator payloadAllocator) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withSparseIndexPolicy(SparseIndexPolicy sparseIndexPolicy) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }

    public AolStorageOptions withCheckpointPolicy(CheckpointPolicy checkpointPolicy) {
        return new AolStorageOptions(syncAck, dataBatchConfig, ackBatchConfig, fsyncMode,
                dataRolloverPolicy, stateRolloverPolicy, payloadAllocator, sparseIndexPolicy, checkpointPolicy);
    }
}
