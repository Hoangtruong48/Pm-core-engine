package com.pm.core.scheduler;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.engine.sftp.SftpDownloadDispatcher;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.engine.state.InFlightTaskMonitor;
import com.pm.core.model.entity.PmTask;
import com.pm.core.repository.PmTaskRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

@Component
public class TaskDispatcherScheduler implements SchedulingConfigurer {

    private static final Logger log = LoggerFactory.getLogger(TaskDispatcherScheduler.class);

    private final PmEngineProperties properties;
    private final PmTaskRepository taskRepository;
    private final EngineQueues engineQueues;
    private final ObjectProvider<SftpDownloadDispatcher> downloadDispatcherProvider;
    private final ObjectProvider<InFlightTaskMonitor> inFlightMonitorProvider;

    public TaskDispatcherScheduler(
            PmEngineProperties properties,
            PmTaskRepository taskRepository,
            EngineQueues engineQueues,
            ObjectProvider<SftpDownloadDispatcher> downloadDispatcherProvider,
            ObjectProvider<InFlightTaskMonitor> inFlightMonitorProvider
    ) {
        this.properties = properties;
        this.taskRepository = taskRepository;
        this.engineQueues = engineQueues;
        this.downloadDispatcherProvider = downloadDispatcherProvider;
        this.inFlightMonitorProvider = inFlightMonitorProvider;
    }

    @Override
    public void configureTasks(ScheduledTaskRegistrar taskRegistrar) {
        long fixedDelayMs = properties.engine().pollFixedDelayMs();
        taskRegistrar.addFixedDelayTask(this::pollAndDispatch, Duration.ofMillis(fixedDelayMs));
    }

    public void pollAndDispatch() {
        InFlightTaskMonitor monitor = inFlightMonitorProvider.getIfAvailable();
        SftpDownloadDispatcher dispatcher = downloadDispatcherProvider.getIfAvailable();
        if (monitor == null || dispatcher == null || !monitor.isAcceptingTasks()) {
            return;
        }

        PmEngineProperties.EngineProperties eng = properties.engine();
        PmEngineProperties.BackpressureProperties bp = eng.backpressure();

        int fileQueueFree = engineQueues.fileQueueRemainingCapacity();
        int dbQueueFree = engineQueues.dbQueueRemainingCapacity();
        int sftpMoveFree = engineQueues.sftpMoveQueueRemainingCapacity();
        int statusUpdateFree = engineQueues.statusUpdateQueueRemainingCapacity();
        int totalInFlight = dispatcher.getPendingTaskCount()
                + engineQueues.fileQueue().size()
                + monitor.getActiveTaskCount();

        if (fileQueueFree < bp.minFileQueueFree()
                || dbQueueFree < bp.minDbQueueFree()
                || sftpMoveFree < bp.minSftpMoveQueueFree()
                || statusUpdateFree < eng.pollBatchSize()
                || totalInFlight >= bp.maxInFlightTasks()) {
            log.debug(
                    "Backpressure active — skipping poll (fileFree={}, dbFree={}, moveFree={}, statusFree={}, inFlight={}/{})",
                    fileQueueFree, dbQueueFree, sftpMoveFree, statusUpdateFree, totalInFlight, bp.maxInFlightTasks()
            );
            return;
        }

        int allowedByInFlight = bp.maxInFlightTasks() - totalInFlight;
        int effectiveLimit = Math.min(eng.pollBatchSize(), Math.min(fileQueueFree, allowedByInFlight));
        if (effectiveLimit <= 0) {
            return;
        }

        try {
            List<PmTask> claimedTasks = taskRepository.claimDueTasks(
                    effectiveLimit,
                    eng.staleProcessingTimeoutSeconds(),
                    eng.maxRetryCount()
            );
            if (!claimedTasks.isEmpty()) {
                log.info("Claimed {} tasks from tbl_pm_task, dispatching to SFTP workers", claimedTasks.size());
                dispatcher.dispatch(claimedTasks);
            }
        } catch (Exception ex) {
            log.error("Error polling/dispatching tasks from tbl_pm_task", ex);
        }
    }
}
