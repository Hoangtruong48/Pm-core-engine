package com.pm.core.engine.writer;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.engine.state.TaskCompletionTracker;
import com.pm.core.model.entity.KpiRecord;
import com.pm.core.repository.CounterGroupSqlRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class PostgresWorker {

    private static final Logger log = LoggerFactory.getLogger(PostgresWorker.class);

    private final EngineQueues engineQueues;
    private final JdbcTemplate jdbcTemplate;
    private final CounterGroupSqlRegistry sqlRegistry;
    private final KafkaWriteService kafkaWriteService;
    private final TaskCompletionTracker completionTracker;
    private final int workerThreads;
    private final int batchSize;
    private final int drainSize;

    private final AtomicBoolean drainMode = new AtomicBoolean(false);
    private volatile ExecutorService executor;

    public PostgresWorker(
            EngineQueues engineQueues,
            JdbcTemplate jdbcTemplate,
            CounterGroupSqlRegistry sqlRegistry,
            KafkaWriteService kafkaWriteService,
            TaskCompletionTracker completionTracker,
            PmEngineProperties properties
    ) {
        this.engineQueues = engineQueues;
        this.jdbcTemplate = jdbcTemplate;
        this.sqlRegistry = sqlRegistry;
        this.kafkaWriteService = kafkaWriteService;
        this.completionTracker = completionTracker;
        this.workerThreads = properties.engine().postgresThreads();
        this.batchSize = properties.engine().postgresBatchSize();
        this.drainSize = properties.engine().postgresDrainSize();
    }

    public synchronized void start() {
        if (executor != null && !executor.isShutdown()) {
            return;
        }
        drainMode.set(false);
        AtomicInteger seq = new AtomicInteger(1);
        this.executor = Executors.newFixedThreadPool(workerThreads, r -> {
            Thread t = new Thread(r, "pm-pg-worker-" + seq.getAndIncrement());
            t.setDaemon(false);
            return t;
        });
        for (int i = 0; i < workerThreads; i++) {
            executor.submit(this::runLoop);
        }
        log.info("Started PostgresWorker with {} fixed threads (batchSize={}, drainSize={})",
                workerThreads, batchSize, drainSize);
    }

    public synchronized void drainAndAwait(Duration timeout) {
        ExecutorService exec = this.executor;
        if (exec == null) {
            return;
        }
        log.info("Draining PostgresWorker (remaining dbQueue={})", engineQueues.dbQueue().size());
        drainMode.set(true);
        exec.shutdown();
        try {
            if (!exec.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("PostgresWorker did not finish draining within {} ms — forcing shutdownNow", timeout.toMillis());
                exec.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            exec.shutdownNow();
        }
    }

    private void runLoop() {
        ArrayBlockingQueue<KpiRecord> dbQueue = engineQueues.dbQueue();
        List<KpiRecord> drained = new ArrayList<>(drainSize);

        while (!drainMode.get() || !dbQueue.isEmpty()) {
            drained.clear();
            KpiRecord first;
            try {
                first = dbQueue.poll(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
            if (first == null) {
                continue;
            }
            drained.add(first);
            dbQueue.drainTo(drained, drainSize - 1);

            try {
                List<PostgresBatchProcessor.PreparedBatch> batches =
                        PostgresBatchProcessor.prepareBatches(drained, batchSize);
                for (PostgresBatchProcessor.PreparedBatch batch : batches) {
                    processSingleBatch(batch);
                }
            } catch (Exception ex) {
                log.error("Unhandled exception in PostgresWorker loop for {} drained records", drained.size(), ex);
            } catch (Error err) {
                log.error("Fatal Error in PostgresWorker thread", err);
                throw err;
            }
        }
    }

    private void processSingleBatch(PostgresBatchProcessor.PreparedBatch batch) {
        // Step 1: PostgresWrite (no DB connection held beyond this statement)
        try {
            String upsertSql = sqlRegistry.getUpsertSql(batch.counterGroupId());
            executeBatchUpsert(upsertSql, batch.dbRecords());
        } catch (Exception ex) {
            String err = "PostgresWrite failed (group=" + batch.counterGroupId() + ", size="
                    + batch.dbRecords().size() + "): " + rootMessage(ex);
            log.error(err, ex);
            markAllTasksFailed(batch.originalCountByTaskId(), "POSTGRES_WRITE", err);
            // Strictly DO NOT proceed to KafkaWrite when PostgresWrite fails
            return;
        }

        // Step 2: KafkaWrite (strictly sequential after PostgresWrite succeeds)
        try {
            kafkaWriteService.sendBatchAndAwait(batch.kafkaRecords());
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String err = "KafkaWrite failed (group=" + batch.counterGroupId() + ", size="
                    + batch.kafkaRecords().size() + "): " + rootMessage(ex);
            log.error(err, ex);
            markAllTasksFailed(batch.originalCountByTaskId(), "KAFKA_WRITE", err);
            return;
        }

        // Step 3: Notify TaskCompletionTracker ONLY after both PostgresWrite and KafkaWrite succeeded
        for (Map.Entry<Long, Integer> entry : batch.originalCountByTaskId().entrySet()) {
            completionTracker.onRecordsCompleted(entry.getKey(), entry.getValue());
        }
    }

    private void executeBatchUpsert(String sql, List<KpiRecord> records) {
        jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                KpiRecord r = records.get(i);
                ps.setInt(1, r.cellId());
                ps.setLong(2, r.ropTime());
                ps.setInt(3, r.c1());
                ps.setInt(4, r.c2());
                ps.setInt(5, r.c3());
                ps.setShort(6, r.c4());
                ps.setShort(7, r.c5());
            }

            @Override
            public int getBatchSize() {
                return records.size();
            }
        });
    }

    private void markAllTasksFailed(Map<Long, Integer> countByTaskId, String stepName, String errorMessage) {
        for (Long taskId : countByTaskId.keySet()) {
            completionTracker.onTaskFailed(taskId, stepName, errorMessage);
        }
    }

    private static String rootMessage(Throwable t) {
        Throwable curr = t;
        while (curr.getCause() != null) {
            curr = curr.getCause();
        }
        return curr.getMessage() != null ? curr.getMessage() : curr.getClass().getSimpleName();
    }
}
