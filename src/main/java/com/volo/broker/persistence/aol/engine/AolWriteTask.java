package com.volo.broker.persistence.aol.engine;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.checkpoint.CheckpointCapture;
import com.volo.broker.persistence.aol.state.StateJournalSegment;
import com.volo.broker.persistence.aol.state.StateOpType;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Internal write and control commands processed by {@link MpscBatchWriter}.
 */
sealed interface AolWriteTask permits
        AolWriteTask.DataTask,
        AolWriteTask.StateTask,
        AolWriteTask.CheckpointCaptureTask,
        AolWriteTask.DetachObsoleteStateSegmentsTask {

    String queuePath();

    void fail(Throwable cause);

    record DataTask(
            String queuePath,
            QueuedMessage message,
            CompletableFuture<WriteResult> future
    ) implements AolWriteTask {
        @Override
        public void fail(Throwable cause) {
            if (future != null) {
                future.completeExceptionally(cause);
            }
        }
    }

    record StateTask(
            String queuePath,
            long queueOffset,
            StateOpType opType,
            CompletableFuture<Void> future
    ) implements AolWriteTask {
        @Override
        public void fail(Throwable cause) {
            if (future != null) {
                future.completeExceptionally(cause);
            }
        }
    }

    record CheckpointCaptureTask(
            String queuePath,
            CompletableFuture<CheckpointCapture> future
    ) implements AolWriteTask {
        @Override
        public void fail(Throwable cause) {
            if (future != null) {
                future.completeExceptionally(cause);
            }
        }
    }

    record DetachObsoleteStateSegmentsTask(
            String queuePath,
            long maxAppliedStateSeq,
            CompletableFuture<List<StateJournalSegment>> future
    ) implements AolWriteTask {
        @Override
        public void fail(Throwable cause) {
            if (future != null) {
                future.completeExceptionally(cause);
            }
        }
    }
}
