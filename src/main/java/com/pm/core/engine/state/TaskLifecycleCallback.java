package com.pm.core.engine.state;

import com.pm.core.model.entity.PmTask;

public interface TaskLifecycleCallback {

    void registerTask(PmTask task, int expectedRecords);

    void onEmptyTask(PmTask task);

    void reportAlreadyMovedToDone(long taskId, String note);

    void reportEarlyFailure(long taskId, String stepName, String errorMessage);

    void onTaskFailed(long taskId, String stepName, String errorMessage);
}
