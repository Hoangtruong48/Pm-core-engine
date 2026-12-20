package com.pm.core.model.message;

public record NotifyReadyMessage(
        String messageId,
        String stationId,
        String sftpHost,
        int sftpPort,
        String remoteFilePath,
        long ropTime
) {
}
