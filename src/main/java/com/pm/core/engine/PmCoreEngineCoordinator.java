package com.pm.core.engine;

import com.pm.core.engine.parser.ParseWorker;
import com.pm.core.engine.sftp.SftpClientPool;
import com.pm.core.engine.sftp.SftpDownloadDispatcher;
import com.pm.core.engine.state.TaskCompletionTracker;
import com.pm.core.engine.writer.BatchStatusUpdater;
import com.pm.core.engine.writer.PostgresWorker;
import com.pm.core.scheduler.PartitionMaintenanceJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class PmCoreEngineCoordinator implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PmCoreEngineCoordinator.class);
    private static final int LIFECYCLE_PHASE = Integer.MAX_VALUE - 100;

    private final PartitionMaintenanceJob partitionMaintenanceJob;
    private final BatchStatusUpdater batchStatusUpdater;
    private final TaskCompletionTracker taskCompletionTracker;
    private final PostgresWorker postgresWorker;
    private final ParseWorker parseWorker;
    private final SftpDownloadDispatcher sftpDownloadDispatcher;
    private final SftpClientPool sftpClientPool;

    private final AtomicBoolean running = new AtomicBoolean(false);

    public PmCoreEngineCoordinator(
            PartitionMaintenanceJob partitionMaintenanceJob,
            BatchStatusUpdater batchStatusUpdater,
            TaskCompletionTracker taskCompletionTracker,
            PostgresWorker postgresWorker,
            ParseWorker parseWorker,
            SftpDownloadDispatcher sftpDownloadDispatcher,
            SftpClientPool sftpClientPool
    ) {
        this.partitionMaintenanceJob = partitionMaintenanceJob;
        this.batchStatusUpdater = batchStatusUpdater;
        this.taskCompletionTracker = taskCompletionTracker;
        this.postgresWorker = postgresWorker;
        this.parseWorker = parseWorker;
        this.sftpDownloadDispatcher = sftpDownloadDispatcher;
        this.sftpClientPool = sftpClientPool;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        log.info("Starting PM Core Engine pipeline...");
        try {
            // 1. Ensure UTC partitions exist synchronously before accepting any tasks
            partitionMaintenanceJob.maintainPartitions();

            // 2. Start workers downstream-to-upstream so every stage is ready before upstream pushes
            batchStatusUpdater.start();
            taskCompletionTracker.startMoveWorkers();
            postgresWorker.start();
            parseWorker.start();
            sftpDownloadDispatcher.start();

            // 3. Open intake gate for TaskDispatcherScheduler
            taskCompletionTracker.setAcceptingTasks(true);
            log.info("PM Core Engine started successfully and accepting tasks");
        } catch (Throwable ex) {
            running.set(false);
            throw ex;
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log.info("Initiating 7-step graceful shutdown of PM Core Engine...");

        // Step 1: Stop TaskDispatcherScheduler intake immediately
        taskCompletionTracker.setAcceptingTasks(false);

        // Step 2..6 total max budget = 80s (safely within spring.lifecycle.timeout-per-shutdown-phase: 100s)
        // Step 2: Drain SftpDownloadWorker chunks into fileQueue
        sftpDownloadDispatcher.shutdownAndAwait(Duration.ofSeconds(10));

        // Step 3: Drain 8 ParseWorker threads until fileQueue is empty
        parseWorker.drainAndAwait(Duration.ofSeconds(15));

        // Step 4: Drain 5 PostgresWorker threads until dbQueue is empty (including Kafka acks)
        postgresWorker.drainAndAwait(Duration.ofSeconds(25));

        // Step 5: Drain 4 SftpMoveExecutor threads until sftpMoveQueue is empty
        taskCompletionTracker.drainMoveWorkersAndAwait(Duration.ofSeconds(15));

        // Step 6: Drain BatchStatusUpdater until all SUCCESS/FAILED updates hit PostgreSQL
        batchStatusUpdater.drainAndAwait(Duration.ofSeconds(15));

        // Step 7: Close all SFTP/SSH pooled sessions
        sftpClientPool.close();

        log.info("PM Core Engine graceful shutdown completed");
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return LIFECYCLE_PHASE;
    }
}
