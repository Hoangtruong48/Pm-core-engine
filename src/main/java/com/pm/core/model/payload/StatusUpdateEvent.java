package com.pm.core.model.payload;

import com.pm.core.model.entity.HistoryLogEntry;

public record StatusUpdateEvent(
        long taskId,
        boolean success,
        String stepName,
        String errorMessage
) {
    public static StatusUpdateEvent success(long taskId, String stepName, String note) {
        return new StatusUpdateEvent(taskId, true, stepName, HistoryLogEntry.truncateError(note));
    }

    public static StatusUpdateEvent failure(long taskId, String stepName, String errorMessage) {
        return new StatusUpdateEvent(taskId, false, stepName, HistoryLogEntry.truncateError(errorMessage));
    }
}
