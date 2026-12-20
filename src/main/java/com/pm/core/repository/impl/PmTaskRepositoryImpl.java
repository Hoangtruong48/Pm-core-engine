package com.pm.core.repository.impl;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.entity.HistoryLogEntry;
import com.pm.core.model.entity.PmTask;
import com.pm.core.model.enums.TaskStatus;
import com.pm.core.model.message.NotifyReadyMessage;
import com.pm.core.repository.PmHistoryLogRepository;
import com.pm.core.repository.PmTaskRepository;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Repository
public class PmTaskRepositoryImpl implements PmTaskRepository {

    private static final String BATCH_INSERT_SQL = """
            INSERT INTO tbl_pm_task
                (message_id, station_id, sftp_host, sftp_port, remote_file_path, rop_time, status, process_count, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, 'READY', 0, NOW(), NOW())
            ON CONFLICT (message_id) DO NOTHING
            """;

    private static final String SELECT_DUE_TASKS_SQL = """
            SELECT id, message_id, station_id, sftp_host, sftp_port, remote_file_path,
                   rop_time, status, process_count, next_retry_time, created_at, updated_at
            FROM tbl_pm_task
            WHERE (status = 'READY' AND (next_retry_time IS NULL OR next_retry_time <= NOW()))
               OR (status = 'PROCESSING' AND updated_at < NOW() - MAKE_INTERVAL(secs => ?))
            ORDER BY id ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    private static final String UPDATE_PROCESSING_SQL = """
            UPDATE tbl_pm_task
            SET status = 'PROCESSING',
                process_count = process_count + 1,
                updated_at = NOW()
            WHERE id = ?
            """;

    private static final String UPDATE_MANUAL_ON_DISPATCH_SQL = """
            UPDATE tbl_pm_task
            SET status = 'MANUAL',
                process_count = process_count + 1,
                next_retry_time = NULL,
                updated_at = NOW()
            WHERE id = ?
            """;

    private static final String UPDATE_SUCCESS_SQL = """
            UPDATE tbl_pm_task
            SET status = 'SUCCESS',
                next_retry_time = NULL,
                updated_at = NOW()
            WHERE id = ?
            """;

    private static final String UPDATE_FAILURE_SQL = """
            UPDATE tbl_pm_task
            SET status = CASE WHEN process_count > ? THEN 'MANUAL' ELSE 'READY' END,
                next_retry_time = CASE WHEN process_count > ? THEN NULL ELSE NOW() + MAKE_INTERVAL(secs => ?) END,
                updated_at = NOW()
            WHERE id = ?
            """;

    private static final RowMapper<PmTask> TASK_ROW_MAPPER = (rs, rowNum) -> {
        Timestamp nextRetryTs = rs.getTimestamp("next_retry_time");
        Timestamp createdTs = rs.getTimestamp("created_at");
        Timestamp updatedTs = rs.getTimestamp("updated_at");
        return new PmTask(
                rs.getLong("id"),
                rs.getString("message_id"),
                rs.getString("station_id"),
                rs.getString("sftp_host"),
                rs.getInt("sftp_port"),
                rs.getString("remote_file_path"),
                rs.getLong("rop_time"),
                TaskStatus.valueOf(rs.getString("status")),
                rs.getInt("process_count"),
                nextRetryTs != null ? nextRetryTs.toInstant() : null,
                createdTs != null ? createdTs.toInstant() : null,
                updatedTs != null ? updatedTs.toInstant() : null
        );
    };

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final PmHistoryLogRepository historyLogRepository;
    private final int defaultSftpPort;

    public PmTaskRepositoryImpl(
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager,
            PmHistoryLogRepository historyLogRepository,
            PmEngineProperties properties
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.historyLogRepository = historyLogRepository;
        this.defaultSftpPort = properties.sftp().defaultPort();
    }

    @Override
    public int[] batchInsertReadyTasks(List<NotifyReadyMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return new int[0];
        }
        return jdbcTemplate.batchUpdate(BATCH_INSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                NotifyReadyMessage msg = messages.get(i);
                ps.setString(1, msg.messageId());
                ps.setString(2, msg.stationId());
                ps.setString(3, msg.sftpHost());
                ps.setInt(4, msg.sftpPort() > 0 ? msg.sftpPort() : defaultSftpPort);
                ps.setString(5, msg.remoteFilePath());
                ps.setLong(6, msg.ropTime());
            }

            @Override
            public int getBatchSize() {
                return messages.size();
            }
        });
    }

    @Override
    public List<PmTask> claimDueTasks(int limit, int staleTimeoutSeconds, int maxRetryCount) {
        if (limit <= 0) {
            return List.of();
        }
        List<PmTask> claimed = transactionTemplate.execute(status -> {
            List<PmTask> candidates = jdbcTemplate.query(
                    SELECT_DUE_TASKS_SQL,
                    TASK_ROW_MAPPER,
                    staleTimeoutSeconds,
                    limit
            );
            if (candidates.isEmpty()) {
                return List.of();
            }

            List<PmTask> toManual = new ArrayList<>();
            List<PmTask> toProcess = new ArrayList<>(candidates.size());
            Instant now = Instant.now();

            for (PmTask task : candidates) {
                int nextCount = task.processCount() + 1;
                if (nextCount > maxRetryCount) {
                    toManual.add(task);
                } else {
                    toProcess.add(task.withClaimedProcessing(nextCount, now));
                }
            }

            if (!toManual.isEmpty()) {
                batchUpdateTaskIds(UPDATE_MANUAL_ON_DISPATCH_SQL, toManual.stream().map(PmTask::id).toList());
                List<HistoryLogEntry> manualLogs = toManual.stream()
                        .map(t -> new HistoryLogEntry(
                                t.id(),
                                "DISPATCHER",
                                TaskStatus.MANUAL.name(),
                                "Exceeded max retry count (> " + maxRetryCount + ")"
                        ))
                        .toList();
                historyLogRepository.batchInsert(manualLogs);
            }

            if (!toProcess.isEmpty()) {
                batchUpdateTaskIds(UPDATE_PROCESSING_SQL, toProcess.stream().map(PmTask::id).toList());
            }

            return toProcess;
        });
        return claimed != null ? claimed : List.of();
    }

    @Override
    public void batchMarkSuccess(List<Long> taskIds) {
        if (taskIds == null || taskIds.isEmpty()) {
            return;
        }
        batchUpdateTaskIds(UPDATE_SUCCESS_SQL, taskIds);
    }

    @Override
    public void batchMarkFailure(List<Long> taskIds, int retryDelaySeconds, int maxRetryCount) {
        if (taskIds == null || taskIds.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate(UPDATE_FAILURE_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                ps.setInt(1, maxRetryCount);
                ps.setInt(2, maxRetryCount);
                ps.setInt(3, retryDelaySeconds);
                ps.setLong(4, taskIds.get(i));
            }

            @Override
            public int getBatchSize() {
                return taskIds.size();
            }
        });
    }

    private void batchUpdateTaskIds(String sql, List<Long> taskIds) {
        jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                ps.setLong(1, taskIds.get(i));
            }

            @Override
            public int getBatchSize() {
                return taskIds.size();
            }
        });
    }
}
