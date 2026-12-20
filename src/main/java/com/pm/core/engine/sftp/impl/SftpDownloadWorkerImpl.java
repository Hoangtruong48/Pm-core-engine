package com.pm.core.engine.sftp.impl;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.SftpException;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.engine.sftp.PooledSftpClient;
import com.pm.core.engine.sftp.SftpClientPool;
import com.pm.core.engine.sftp.SftpDownloadDispatcher;
import com.pm.core.engine.sftp.SftpMoveService;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.engine.state.TaskLifecycleCallback;
import com.pm.core.model.entity.PmTask;
import com.pm.core.model.payload.FilePayload;
import com.pm.core.model.payload.SftpServerKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class SftpDownloadWorkerImpl implements SftpDownloadDispatcher {

    private static final Logger log = LoggerFactory.getLogger(SftpDownloadWorkerImpl.class);
    private static final int INITIAL_BUFFER_BYTES = 16 * 1024;
    private static final int IO_CHUNK_BYTES = 8 * 1024;

    private final SftpClientPool sftpClientPool;
    private final SftpMoveService sftpMoveService;
    private final EngineQueues engineQueues;
    private final ObjectProvider<TaskLifecycleCallback> lifecycleCallbackProvider;
    private final int workerThreads;
    private final int chunkSize;

    private final AtomicInteger pendingTasks = new AtomicInteger(0);
    private volatile ExecutorService executor;

    public SftpDownloadWorkerImpl(
            SftpClientPool sftpClientPool,
            SftpMoveService sftpMoveService,
            EngineQueues engineQueues,
            ObjectProvider<TaskLifecycleCallback> lifecycleCallbackProvider,
            PmEngineProperties properties
    ) {
        this.sftpClientPool = sftpClientPool;
        this.sftpMoveService = sftpMoveService;
        this.engineQueues = engineQueues;
        this.lifecycleCallbackProvider = lifecycleCallbackProvider;
        this.workerThreads = properties.engine().sftpDownloadThreads();
        this.chunkSize = Math.max(1, properties.engine().sftpChunkSize());
    }

    @Override
    public synchronized void start() {
        if (executor != null && !executor.isShutdown()) {
            return;
        }
        AtomicInteger threadSeq = new AtomicInteger(1);
        ThreadFactory factory = r -> {
            Thread t = new Thread(r, "pm-sftp-dl-" + threadSeq.getAndIncrement());
            t.setDaemon(false);
            return t;
        };
        this.executor = new ThreadPoolExecutor(
                workerThreads,
                workerThreads,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(512),
                factory,
                (runnable, pool) -> {
                    if (pool.isShutdown()) {
                        throw new RejectedExecutionException("SftpDownloadWorker is shutting down");
                    }
                    runnable.run();
                }
        );
        log.info("Started SftpDownloadWorker with {} threads (chunkSize={})", workerThreads, chunkSize);
    }

    @Override
    public synchronized void shutdownAndAwait(Duration timeout) {
        ExecutorService exec = this.executor;
        if (exec == null) {
            return;
        }
        log.info("Shutting down SftpDownloadWorker (pendingTasks={})", pendingTasks.get());
        exec.shutdown();
        try {
            if (!exec.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("SftpDownloadWorker did not terminate within {} ms — forcing shutdownNow", timeout.toMillis());
                exec.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            exec.shutdownNow();
        }
    }

    @Override
    public void dispatch(List<PmTask> tasks) {
        if (tasks == null || tasks.isEmpty()) {
            return;
        }
        ExecutorService exec = this.executor;
        if (exec == null || exec.isShutdown()) {
            log.warn("SftpDownloadWorker is not running — dropping dispatch of {} tasks (will recover on next poll)", tasks.size());
            return;
        }

        Map<SftpServerKey, List<PmTask>> groupedByServer = new LinkedHashMap<>();
        for (PmTask task : tasks) {
            groupedByServer.computeIfAbsent(task.serverKey(), k -> new ArrayList<>()).add(task);
        }

        for (Map.Entry<SftpServerKey, List<PmTask>> entry : groupedByServer.entrySet()) {
            SftpServerKey serverKey = entry.getKey();
            List<PmTask> serverTasks = entry.getValue();
            for (int start = 0; start < serverTasks.size(); start += chunkSize) {
                if (exec.isShutdown()) {
                    log.warn("SftpDownloadWorker shut down mid-dispatch — remaining tasks will recover on next poll");
                    return;
                }
                int end = Math.min(start + chunkSize, serverTasks.size());
                List<PmTask> chunk = new ArrayList<>(serverTasks.subList(start, end));
                pendingTasks.addAndGet(chunk.size());
                try {
                    exec.submit(() -> processChunk(serverKey, chunk));
                } catch (RejectedExecutionException ex) {
                    pendingTasks.addAndGet(-chunk.size());
                    log.warn("Rejected SFTP chunk of {} tasks during shutdown (will recover via stale timeout)", chunk.size());
                    return;
                }
            }
        }
    }

    @Override
    public int getPendingTaskCount() {
        return pendingTasks.get();
    }

    private void processChunk(SftpServerKey serverKey, List<PmTask> chunk) {
        PooledSftpClient client = null;
        TaskLifecycleCallback callback = lifecycleCallbackProvider.getIfAvailable();
        int remainingInChunk = chunk.size();

        try {
            for (PmTask task : chunk) {
                try {
                    if (client != null && !client.isConnected()) {
                        sftpClientPool.invalidateQuietly(serverKey, client);
                        client = null;
                    }
                    if (client == null) {
                        client = sftpClientPool.borrowClient(serverKey);
                    }
                    downloadSingleTask(task, client.channel());
                } catch (SftpException ex) {
                    if (ex.id == ChannelSftp.SSH_FX_NO_SUCH_FILE) {
                        handleMissingSourceFile(task, client, callback);
                    } else {
                        if (client != null && (!client.isConnected() || SftpClientPool.isTransportFailure(ex))) {
                            sftpClientPool.invalidateQuietly(serverKey, client);
                            client = null;
                        }
                        failEarly(callback, task.id(), "SFTP error (" + ex.id + "): " + ex.getMessage());
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    failEarly(callback, task.id(), "SFTP download interrupted: " + ex.getMessage());
                    break;
                } catch (Exception ex) {
                    if (client != null) {
                        sftpClientPool.invalidateQuietly(serverKey, client);
                        client = null;
                    }
                    failEarly(callback, task.id(), "SFTP download failed: " + ex.getMessage());
                } finally {
                    remainingInChunk--;
                    pendingTasks.decrementAndGet();
                }
            }
        } finally {
            if (remainingInChunk > 0) {
                pendingTasks.addAndGet(-remainingInChunk);
            }
            if (client != null) {
                if (client.isConnected()) {
                    sftpClientPool.returnClient(serverKey, client);
                } else {
                    sftpClientPool.invalidateQuietly(serverKey, client);
                }
            }
        }
    }

    private void downloadSingleTask(PmTask task, ChannelSftp channel) throws Exception {
        byte[] content = readRemoteBytes(channel, task.remoteFilePath());
        engineQueues.fileQueue().put(new FilePayload(task, content));
    }

    private void handleMissingSourceFile(PmTask task, PooledSftpClient client, TaskLifecycleCallback callback) {
        String donePath = sftpMoveService.buildDoneFilePath(task.remoteFilePath());
        if (client != null && client.isConnected() && SftpMoveService.exists(client.channel(), donePath)) {
            log.info(
                    "Task {} source file {} missing, but found in done ({}) — marking SUCCESS without re-processing",
                    task.id(), task.remoteFilePath(), donePath
            );
            if (callback != null) {
                callback.reportAlreadyMovedToDone(task.id(), "File already moved to done in previous attempt: " + donePath);
            }
            return;
        }
        failEarly(callback, task.id(), "Remote file not found in upload or done: " + task.remoteFilePath());
    }

    private byte[] readRemoteBytes(ChannelSftp channel, String remoteFilePath) throws Exception {
        try (InputStream in = channel.get(remoteFilePath);
             ByteArrayOutputStream out = new ByteArrayOutputStream(INITIAL_BUFFER_BYTES)) {
            byte[] buffer = new byte[IO_CHUNK_BYTES];
            int read;
            while ((read = in.read(buffer)) != -1) {
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        }
    }

    private void failEarly(TaskLifecycleCallback callback, long taskId, String errorMessage) {
        log.warn("SFTP download failed for taskId={}: {}", taskId, errorMessage);
        if (callback != null) {
            callback.reportEarlyFailure(taskId, "SFTP_DOWNLOAD", errorMessage);
        }
    }
}
