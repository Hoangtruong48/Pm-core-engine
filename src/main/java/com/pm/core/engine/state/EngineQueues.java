package com.pm.core.engine.state;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.entity.KpiRecord;
import com.pm.core.model.entity.PmTask;
import com.pm.core.model.payload.FilePayload;
import com.pm.core.model.payload.StatusUpdateEvent;
import org.springframework.stereotype.Component;

import java.util.concurrent.ArrayBlockingQueue;

@Component
public class EngineQueues {

    private final ArrayBlockingQueue<FilePayload> fileQueue;
    private final ArrayBlockingQueue<KpiRecord> dbQueue;
    private final ArrayBlockingQueue<PmTask> sftpMoveQueue;
    private final ArrayBlockingQueue<StatusUpdateEvent> statusUpdateQueue;

    public EngineQueues(PmEngineProperties properties) {
        PmEngineProperties.EngineProperties eng = properties.engine();
        this.fileQueue = new ArrayBlockingQueue<>(eng.fileQueueCapacity());
        this.dbQueue = new ArrayBlockingQueue<>(eng.dbQueueCapacity());
        this.sftpMoveQueue = new ArrayBlockingQueue<>(eng.sftpMoveQueueCapacity());
        this.statusUpdateQueue = new ArrayBlockingQueue<>(eng.statusUpdateQueueCapacity());
    }

    public ArrayBlockingQueue<FilePayload> fileQueue() {
        return fileQueue;
    }

    public ArrayBlockingQueue<KpiRecord> dbQueue() {
        return dbQueue;
    }

    public ArrayBlockingQueue<PmTask> sftpMoveQueue() {
        return sftpMoveQueue;
    }

    public ArrayBlockingQueue<StatusUpdateEvent> statusUpdateQueue() {
        return statusUpdateQueue;
    }

    public int fileQueueRemainingCapacity() {
        return fileQueue.remainingCapacity();
    }

    public int dbQueueRemainingCapacity() {
        return dbQueue.remainingCapacity();
    }

    public int sftpMoveQueueRemainingCapacity() {
        return sftpMoveQueue.remainingCapacity();
    }

    public int statusUpdateQueueRemainingCapacity() {
        return statusUpdateQueue.remainingCapacity();
    }
}
