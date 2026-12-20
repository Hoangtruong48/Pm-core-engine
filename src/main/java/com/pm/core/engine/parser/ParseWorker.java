package com.pm.core.engine.parser;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.engine.state.TaskLifecycleCallback;
import com.pm.core.model.entity.KpiRecord;
import com.pm.core.model.entity.PmTask;
import com.pm.core.model.payload.FilePayload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class ParseWorker {

    private static final Logger log = LoggerFactory.getLogger(ParseWorker.class);

    private final EngineQueues engineQueues;
    private final Stax3gppParser parser;
    private final ObjectProvider<TaskLifecycleCallback> lifecycleCallbackProvider;
    private final int parseThreads;

    private final AtomicBoolean drainMode = new AtomicBoolean(false);
    private volatile ExecutorService executor;

    public ParseWorker(
            EngineQueues engineQueues,
            Stax3gppParser parser,
            ObjectProvider<TaskLifecycleCallback> lifecycleCallbackProvider,
            PmEngineProperties properties
    ) {
        this.engineQueues = engineQueues;
        this.parser = parser;
        this.lifecycleCallbackProvider = lifecycleCallbackProvider;
        this.parseThreads = properties.engine().parseThreads();
    }

    public synchronized void start() {
        if (executor != null && !executor.isShutdown()) {
            return;
        }
        drainMode.set(false);
        AtomicInteger seq = new AtomicInteger(1);
        this.executor = Executors.newFixedThreadPool(parseThreads, r -> {
            Thread t = new Thread(r, "pm-parse-" + seq.getAndIncrement());
            t.setDaemon(false);
            return t;
        });
        for (int i = 0; i < parseThreads; i++) {
            executor.submit(this::runLoop);
        }
        log.info("Started ParseWorker with {} threads", parseThreads);
    }

    public synchronized void drainAndAwait(Duration timeout) {
        ExecutorService exec = this.executor;
        if (exec == null) {
            return;
        }
        log.info("Draining ParseWorker (remaining fileQueue={})", engineQueues.fileQueue().size());
        drainMode.set(true);
        exec.shutdown();
        try {
            if (!exec.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("ParseWorker did not finish draining within {} ms — forcing shutdownNow", timeout.toMillis());
                exec.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            exec.shutdownNow();
        }
    }

    private void runLoop() {
        ArrayBlockingQueue<FilePayload> fileQueue = engineQueues.fileQueue();
        ArrayBlockingQueue<KpiRecord> dbQueue = engineQueues.dbQueue();

        while (!drainMode.get() || !fileQueue.isEmpty()) {
            FilePayload payload;
            try {
                payload = fileQueue.poll(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
            if (payload == null) {
                continue;
            }
            try {
                processPayload(payload, dbQueue);
            } catch (Exception ex) {
                log.error("Unhandled exception in ParseWorker for taskId={}", payload.task().id(), ex);
            } catch (Error err) {
                log.error("Fatal Error in ParseWorker thread", err);
                throw err;
            }
        }
    }

    private void processPayload(FilePayload payload, ArrayBlockingQueue<KpiRecord> dbQueue) {
        PmTask task = payload.task();
        TaskLifecycleCallback callback = lifecycleCallbackProvider.getIfAvailable();

        List<KpiRecord> records;
        try {
            records = parser.parse(task, payload.content());
        } catch (Exception ex) {
            log.warn("Parse failed for taskId={}: {}", task.id(), ex.getMessage());
            if (callback != null) {
                callback.reportEarlyFailure(task.id(), "PARSE", ex.getMessage());
            }
            return;
        }

        if (records.isEmpty()) {
            log.info("Empty KPI file (0 records) for taskId={}, path={}", task.id(), task.remoteFilePath());
            if (callback != null) {
                callback.onEmptyTask(task);
            }
            return;
        }

        // Happens-before invariant: register BEFORE enqueuing first record into dbQueue
        if (callback != null) {
            callback.registerTask(task, records.size());
        }

        try {
            for (KpiRecord record : records) {
                dbQueue.put(record);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while enqueuing KPI records into dbQueue for taskId={}", task.id());
            if (callback != null) {
                callback.onTaskFailed(task.id(), "ENQUEUE_DB", "Interrupted while enqueuing to dbQueue");
            }
        } catch (Exception ex) {
            log.error("Unexpected error enqueuing KPI records for taskId={}", task.id(), ex);
            if (callback != null) {
                callback.onTaskFailed(task.id(), "ENQUEUE_DB", ex.getMessage());
            }
        }
    }
}
