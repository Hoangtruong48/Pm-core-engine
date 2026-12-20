package com.pm.core.model.entity;

public record HistoryLogEntry(
        long taskId,
        String stepName,
        String status,
        String errorMessage
) {
    public static final int MAX_ERROR_LENGTH = 1000;

    public HistoryLogEntry {
        errorMessage = truncateError(errorMessage);
    }

    public static String truncateError(String message) {
        if (message == null) {
            return null;
        }
        if (message.length() <= MAX_ERROR_LENGTH) {
            return message;
        }
        return message.substring(0, MAX_ERROR_LENGTH);
    }
}
