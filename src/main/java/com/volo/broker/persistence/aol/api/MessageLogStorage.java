package com.volo.broker.persistence.aol.api;

import com.volo.broker.broker.message.QueuedMessage;

import java.io.Closeable;
import java.io.IOException;

/**
 * Low-level storage interface for appending, acknowledging, and recovering
 * message streams in append-only log files.
 */
public interface MessageLogStorage extends Closeable {

    /**
     * Appends a message to the queue's data log and returns the assigned offset and physical position.
     *
     * @param queuePath logical queue path
     * @param message   the message to persist
     * @return offset and file position of the persisted message
     * @throws IOException if a physical I/O error occurs
     */
    WriteResult append(String queuePath, QueuedMessage message) throws IOException;

    /**
     * Records a consumer acknowledgment for the specified message offset.
     *
     * @param queuePath   logical queue path
     * @param queueOffset monotonic queue offset being acknowledged
     * @throws IOException if a physical I/O error occurs
     */
    void acknowledge(String queuePath, long queueOffset) throws IOException;

    /**
     * Records a terminal DROP event (e.g., dead-letter / expired / discarded) for the specified offset.
     *
     * @param queuePath   logical queue path
     * @param queueOffset monotonic queue offset being dropped
     * @throws IOException if a physical I/O error occurs
     */
    default void drop(String queuePath, long queueOffset) throws IOException {
        acknowledge(queuePath, queueOffset);
    }

    /**
     * Recovers all unacknowledged (live) messages for the specified queue.
     *
     * @param queuePath logical queue path
     * @return live messages and the next offset to assign
     * @throws IOException if a physical I/O error occurs
     */
    RecoveryResult recover(String queuePath) throws IOException;

    /**
     * Closes open resources, unregisters the queue from the engine, and removes its log files.
     *
     * @param queuePath logical queue path
     * @throws IOException if a physical I/O error occurs
     */
    void deleteQueue(String queuePath) throws IOException;

    /**
     * Forces a checkpoint snapshot and obsolete state-log cleanup for the given queue.
     *
     * @return {@code true} if a checkpoint was written
     */
    default boolean checkpoint(String queuePath) throws IOException {
        return false;
    }

    /**
     * Evaluates checkpoint triggers for all open queues and writes due snapshots.
     *
     * @return number of checkpoints written
     */
    default int checkpointAllDue() {
        return 0;
    }
}

