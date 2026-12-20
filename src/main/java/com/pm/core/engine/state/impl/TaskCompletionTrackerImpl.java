package com.pm.core.engine.state.impl;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.engine.sftp.SftpMoveService;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.engine.state.TaskCompletionTracker;
import com.pm.core.engine.writer.BatchStatusUpdater;
import com.pm.core.model.entity.PmTask;
import com.pm.core.model.payload.StatusUpdateEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class TaskCompletionTrackerImpl implements TaskCompletionTracker, SchedulingConfigurer {

    private static final Logger log = LoggerFactory.getLogger(TaskCompletionTrackerImpl.class);

    static final class TaskProgress {
        final PmTask task;
        final int expectedRecords;
        final AtomicInteger completedRecords = new AtomicInteger(0);
        final AtomicBoolean failed = new AtomicBoolean(false);
        final AtomicBoolean finalized = new AtomicBoolean(false);
        final long registeredAtEpochMs;

        TaskProgress(PmTask task, int expectedRecords, long registeredAtEpochMs) {
            this.task = task;
            this.expectedRecords = expectedRecords;
            this.registeredAtEpochMs = registeredAtEpochMs;
        }
    }

    private final ConcurrentHashMap<Long, TaskProgress> activeTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, String> moveNotes = new ConcurrentHashMap<>();

    private final EngineQueues engineQueues;
    private final SftpMoveService sftpMoveService;
    private final BatchStatusUpdater batchStatusUpdater;
    private final int sftpMoveThreads;
    private final long staleTrackerMaxAgeMs;

    private final AtomicBoolean acceptingTasks = new AtomicBoolean(false);
    private final AtomicBoolean moveDrainMode = new AtomicBoolean(false);
    private volatile ExecutorService moveExecutor;

    public TaskCompletionTrackerImpl(
            EngineQueues engineQueues,
            SftpMoveService sftpMoveService,
            BatchStatusUpdater batchStatusUpdater,
            PmEngineProperties properties
    ) {
        this.engineQueues = engineQueues;
        this.sftpMoveService = sftpMoveService;
        this.batchStatusUpdater = batchStatusUpdater;
        this.sftpMoveThreads = properties.engine().sftpMoveThreads();
        this.staleTrackerMaxAgeMs = properties.engine().staleTrackerMaxAgeMs();
    }

    @Override
    public void configureTasks(ScheduledTaskRegistrar taskRegistrar) {
        taskRegistrar.addFixedDelayTask(
                () -> evictStaleTasks(staleTrackerMaxAgeMs, System.currentTimeMillis()),
                Duration.ofSeconds(60)
        );
    }

    @Override
    public synchronized void startMoveWorkers() {
        if (moveExecutor != null && !moveExecutor.isShutdown()) {
            return;
        }
        moveDrainMode.set(false);
        AtomicInteger seq = new AtomicInteger(1);
        this.moveExecutor = Executors.newFixedThreadPool(sftpMoveThreads, r -> {
            Thread t = new Thread(r, "pm-sftp-move-" + seq.getAndIncrement());
            t.setDaemon(false);
            return t;
        });
        for (int i = 0; i < sftpMoveThreads; i++) {
            moveExecutor.submit(this::runMoveLoop);
        }
        log.info("Started SftpMoveExecutor inside TaskCompletionTracker with {} threads", sftpMoveThreads);
    }

    @Override
    public synchronized void drainMoveWorkersAndAwait(Duration timeout) {
        ExecutorService exec = this.moveExecutor;
        if (exec == null) {
            return;
        }
        log.info("Draining SftpMoveExecutor (remaining sftpMoveQueue={})", engineQueues.sftpMoveQueue().size());
        moveDrainMode.set(true);
        exec.shutdown();
        try {
            if (!exec.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("SftpMoveExecutor did not finish within {} ms — forcing shutdownNow", timeout.toMillis());
                exec.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            exec.shutdownNow();
        } finally {
            moveNotes.clear();
        }
    }

    @Override
    public void setAcceptingTasks(boolean accepting) {
        this.acceptingTasks.set(accepting);
    }

    @Override
    public boolean isAcceptingTasks() {
        return acceptingTasks.get();
    }

    @Override
    public int getActiveTaskCount() {
        return activeTasks.size();
    }

    @Override
    public void registerTask(PmTask task, int expectedRecords) {
        registerTask(task, expectedRecords, System.currentTimeMillis());
    }

    void registerTask(PmTask task, int expectedRecords, long nowEpochMs) {
        if (expectedRecords <= 0) {
            onEmptyTask(task);
            return;
        }
        TaskProgress fresh = new TaskProgress(task, expectedRecords, nowEpochMs);
        TaskProgress previous = activeTasks.put(task.id(), fresh);
        if (previous != null) {
            previous.failed.set(true);
            previous.finalized.set(true);
            log.warn("Replaced existing in-flight TaskProgress for re-dispatched taskId={}", task.id());
        }
    }

    @Override
    public void onEmptyTask(PmTask task) {
        moveNotes.put(task.id(), "Empty file (0 KPI records)");
        enqueueForSftpMove(task);
    }

    @Override
    public void reportAlreadyMovedToDone(long taskId, String note) {
        batchStatusUpdater.enqueue(StatusUpdateEvent.success(taskId, "SFTP_DOWNLOAD", note));
    }

    @Override
    public void reportEarlyFailure(long taskId, String stepName, String errorMessage) {
        batchStatusUpdater.enqueue(StatusUpdateEvent.failure(taskId, stepName, errorMessage));
    }

    @Override
    public void onRecordsCompleted(long taskId, int deltaCount) {
        if (deltaCount <= 0) {
            return;
        }
        TaskProgress progress = activeTasks.get(taskId);
        if (progress == null || progress.failed.get()) {
            return;
        }
        int done = progress.completedRecords.addAndGet(deltaCount);
        if (done == progress.expectedRecords
                && !progress.failed.get()
                && progress.finalized.compareAndSet(false, true)) {
            activeTasks.remove(taskId, progress);
            enqueueForSftpMove(progress.task);
        }
    }

    @Override
    public void onTaskFailed(long taskId, String stepName, String errorMessage) {
        TaskProgress progress = activeTasks.get(taskId);
        if (progress == null) {
            return;
        }
        progress.failed.set(true);
        if (progress.finalized.compareAndSet(false, true)) {
            activeTasks.remove(taskId, progress);
            batchStatusUpdater.enqueue(StatusUpdateEvent.failure(taskId, stepName, errorMessage));
        }
    }

    @Override
    public int evictStaleTasks(long maxAgeMs, long nowEpochMs) {
        int evicted = 0;
        Iterator<Map.Entry<Long, TaskProgress>> it = activeTasks.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, TaskProgress> entry = it.next();
            TaskProgress progress = entry.getValue();
            if (nowEpochMs - progress.registeredAtEpochMs > maxAgeMs) {
                progress.failed.set(true);
                progress.finalized.set(true);
                if (activeTasks.remove(entry.getKey(), progress)) {
                    evicted++;
                    log.warn(
                            "Evicted stale in-flight taskId={} from TaskCompletionTracker (completed={}/{}, ageMs={})",
                            entry.getKey(),
                            progress.completedRecords.get(),
                            progress.expectedRecords,
                            nowEpochMs - progress.registeredAtEpochMs
                    );
                }
            }
        }
        return evicted;
    }

    private void enqueueForSftpMove(PmTask task) {
        try {
            engineQueues.sftpMoveQueue().put(task);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            moveNotes.remove(task.id());
            batchStatusUpdater.enqueue(StatusUpdateEvent.failure(
                    task.id(), "SFTP_MOVE", "Interrupted while queuing SFTP move"
            ));
        }
    }

    private void runMoveLoop() {
        ArrayBlockingQueue<PmTask> queue = engineQueues.sftpMoveQueue();
        while (!moveDrainMode.get() || !queue.isEmpty()) {
            PmTask task;
            try {
                task = queue.poll(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
            if (task == null) {
                continue;
            }
            try {
                executeMoveAndFinalize(task);
            } catch (Exception ex) {
                log.error("Unhandled exception in SftpMoveExecutor for taskId={}", task.id(), ex);
            } catch (Error err) {
                log.error("Fatal Error in SftpMoveExecutor thread", err);
                throw err;
            }
        }
    }

    private void executeMoveAndFinalize(PmTask task) {
        String note = moveNotes.remove(task.id());
        try {
            sftpMoveService.moveToDone(task);
            batchStatusUpdater.enqueue(StatusUpdateEvent.success(task.id(), "COMPLETED", note));
        } catch (Exception ex) {
            log.warn("SFTP move to done failed for taskId={}: {}", task.id(), ex.getMessage());
            batchStatusUpdater.enqueue(StatusUpdateEvent.failure(
                    task.id(), "SFTP_MOVE", "Move to done failed: " + ex.getMessage()
            ));
        }
    }
}
