package com.pm.core.engine.writer;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.model.entity.HistoryLogEntry;
import com.pm.core.model.enums.TaskStatus;
import com.pm.core.model.payload.StatusUpdateEvent;
import com.pm.core.repository.PmHistoryLogRepository;
import com.pm.core.repository.PmTaskRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class BatchStatusUpdater {

    private static final Logger log = LoggerFactory.getLogger(BatchStatusUpdater.class);

    private final EngineQueues engineQueues;
    private final PmTaskRepository taskRepository;
    private final PmHistoryLogRepository historyLogRepository;
    private final TransactionTemplate transactionTemplate;
    private final int batchSize;
    private final long flushIntervalMs;
    private final int retryDelaySeconds;
    private final int maxRetryCount;

    private final AtomicBoolean drainMode = new AtomicBoolean(false);
    private volatile ExecutorService executor;

    public BatchStatusUpdater(
            EngineQueues engineQueues,
            PmTaskRepository taskRepository,
            PmHistoryLogRepository historyLogRepository,
            PlatformTransactionManager transactionManager,
            PmEngineProperties properties
    ) {
        this.engineQueues = engineQueues;
        this.taskRepository = taskRepository;
        this.historyLogRepository = historyLogRepository;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.batchSize = properties.engine().statusUpdaterBatchSize();
        this.flushIntervalMs = properties.engine().statusUpdaterFlushIntervalMs();
        this.retryDelaySeconds = properties.engine().retryDelaySeconds();
        this.maxRetryCount = properties.engine().maxRetryCount();
    }

    public void enqueue(StatusUpdateEvent event) {
        if (event == null) {
            return;
        }
        try {
            engineQueues.statusUpdateQueue().put(event);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while enqueuing status update event for taskId={}", event.taskId(), ex);
        }
    }

    public synchronized void start() {
        if (executor != null && !executor.isShutdown()) {
            return;
        }
        drainMode.set(false);
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "pm-status-updater");
            t.setDaemon(false);
            return t;
        });
        executor.submit(this::runLoop);
        log.info("Started BatchStatusUpdater (batchSize={}, flushIntervalMs={})", batchSize, flushIntervalMs);
    }

    public synchronized void drainAndAwait(Duration timeout) {
        ExecutorService exec = this.executor;
        if (exec == null) {
            return;
        }
        log.info("Draining BatchStatusUpdater (remaining events={})", engineQueues.statusUpdateQueue().size());
        drainMode.set(true);
        exec.shutdown();
        try {
            if (!exec.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("BatchStatusUpdater did not finish draining within {} ms — forcing shutdownNow", timeout.toMillis());
                exec.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            exec.shutdownNow();
        }
    }

    private void runLoop() {
        ArrayBlockingQueue<StatusUpdateEvent> queue = engineQueues.statusUpdateQueue();
        List<StatusUpdateEvent> buffer = new ArrayList<>(batchSize);

        while (!drainMode.get() || !queue.isEmpty()) {
            buffer.clear();
            try {
                StatusUpdateEvent first = queue.poll(flushIntervalMs, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                buffer.add(first);
                queue.drainTo(buffer, batchSize - 1);
                flushBatchWithRetry(buffer);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                if (!buffer.isEmpty()) {
                    flushBatchWithRetry(buffer);
                }
                break;
            } catch (Exception ex) {
                log.error("Unexpected error in BatchStatusUpdater loop", ex);
            } catch (Error err) {
                log.error("Fatal Error in BatchStatusUpdater thread", err);
                throw err;
            }
        }
    }

    private void flushBatchWithRetry(List<StatusUpdateEvent> events) {
        final int maxAttempts = 3;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                flushBatch(events);
                return;
            } catch (Exception ex) {
                if (attempt == maxAttempts) {
                    List<Long> affectedTaskIds = events.stream().map(StatusUpdateEvent::taskId).distinct().toList();
                    log.error(
                            "Permanently failed to flush {} status updates after {} attempts (affected taskIds={})",
                            events.size(), maxAttempts, affectedTaskIds, ex
                    );
                    return;
                }
                log.warn(
                        "Transient DB failure flushing {} status updates (attempt {}/{}), retrying shortly: {}",
                        events.size(), attempt, maxAttempts, ex.getMessage()
                );
                try {
                    Thread.sleep(500L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    void flushBatch(List<StatusUpdateEvent> events) {
        if (events.isEmpty()) {
            return;
        }
        Set<Long> successIds = new LinkedHashSet<>();
        Set<Long> failureIds = new LinkedHashSet<>();
        List<HistoryLogEntry> historyEntries = new ArrayList<>(events.size());

        for (StatusUpdateEvent event : events) {
            if (event.success()) {
                successIds.add(event.taskId());
                historyEntries.add(new HistoryLogEntry(
                        event.taskId(),
                        event.stepName(),
                        TaskStatus.SUCCESS.name(),
                        event.errorMessage()
                ));
            } else {
                failureIds.add(event.taskId());
                historyEntries.add(new HistoryLogEntry(
                        event.taskId(),
                        event.stepName(),
                        "FAILED",
                        event.errorMessage()
                ));
            }
        }
        // Safety guard: failure always overrides success if both ever appear in the same flush window
        successIds.removeAll(failureIds);

        transactionTemplate.executeWithoutResult(tx -> {
            if (!successIds.isEmpty()) {
                taskRepository.batchMarkSuccess(new ArrayList<>(successIds));
            }
            if (!failureIds.isEmpty()) {
                taskRepository.batchMarkFailure(new ArrayList<>(failureIds), retryDelaySeconds, maxRetryCount);
            }
            historyLogRepository.batchInsert(historyEntries);
        });

        log.info(
                "Flushed status batch: success={}, failed={}, historyLogs={}",
                successIds.size(), failureIds.size(), historyEntries.size()
        );
    }
}
