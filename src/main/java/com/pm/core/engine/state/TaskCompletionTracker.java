package com.pm.core.engine.state;

import java.time.Duration;

public interface TaskCompletionTracker extends TaskLifecycleCallback, InFlightTaskMonitor {

    void startMoveWorkers();

    void drainMoveWorkersAndAwait(Duration timeout);

    void setAcceptingTasks(boolean accepting);

    void onRecordsCompleted(long taskId, int deltaCount);

    int evictStaleTasks(long maxAgeMs, long nowEpochMs);
}
