package com.pm.core.repository;

import com.pm.core.model.entity.PmTask;
import com.pm.core.model.message.NotifyReadyMessage;

import java.util.List;

public interface PmTaskRepository {

    int[] batchInsertReadyTasks(List<NotifyReadyMessage> messages);

    List<PmTask> claimDueTasks(int limit, int staleTimeoutSeconds, int maxRetryCount);

    void batchMarkSuccess(List<Long> taskIds);

    void batchMarkFailure(List<Long> taskIds, int retryDelaySeconds, int maxRetryCount);
}
