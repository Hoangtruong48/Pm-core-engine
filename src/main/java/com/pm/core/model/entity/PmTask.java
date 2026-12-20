package com.pm.core.model.entity;

import com.pm.core.model.enums.TaskStatus;
import com.pm.core.model.payload.SftpServerKey;

import java.time.Instant;

public record PmTask(
        long id,
        String messageId,
        String stationId,
        String sftpHost,
        int sftpPort,
        String remoteFilePath,
        long ropTime,
        TaskStatus status,
        int processCount,
        Instant nextRetryTime,
        Instant createdAt,
        Instant updatedAt
) {
    public SftpServerKey serverKey() {
        return new SftpServerKey(sftpHost, sftpPort);
    }

    public PmTask withClaimedProcessing(int newProcessCount, Instant now) {
        return new PmTask(
                id, messageId, stationId, sftpHost, sftpPort, remoteFilePath,
                ropTime, TaskStatus.PROCESSING, newProcessCount, nextRetryTime, createdAt, now
        );
    }
}
