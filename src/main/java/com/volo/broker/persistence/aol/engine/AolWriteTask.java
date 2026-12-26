package com.volo.broker.persistence.aol.engine;

import com.volo.broker.broker.message.QueuedMessage;
import com.volo.broker.persistence.aol.api.WriteResult;
import com.volo.broker.persistence.aol.state.StateOpType;

import java.util.concurrent.CompletableFuture;

/**
 * Internal write commands processed by {@link MpscBatchWriter}.
 */
sealed interface AolWriteTask permits AolWriteTask.DataTask, AolWriteTask.StateTask {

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
}
