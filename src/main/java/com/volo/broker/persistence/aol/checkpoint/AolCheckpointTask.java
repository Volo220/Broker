package com.volo.broker.persistence.aol.checkpoint;

import com.volo.broker.background.BackgroundTask;
import com.volo.broker.background.TaskSchedule;
import com.volo.broker.persistence.aol.api.MessageLogStorage;

import java.util.Objects;

/**
 * Periodic {@link BackgroundTask} triggering due AOL checkpoints across all open queues.
 */
public final class AolCheckpointTask implements BackgroundTask {

    private final MessageLogStorage storage;
    private final TaskSchedule schedule;

    public AolCheckpointTask(MessageLogStorage storage, CheckpointPolicy policy) {
        this.storage = Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(policy, "policy");
        this.schedule = TaskSchedule.ofSeconds(policy.checkPeriodSeconds(), policy.checkPeriodSeconds());
    }

    @Override
    public void run() {
        storage.checkpointAllDue();
    }

    @Override
    public TaskSchedule schedule() {
        return schedule;
    }
}
