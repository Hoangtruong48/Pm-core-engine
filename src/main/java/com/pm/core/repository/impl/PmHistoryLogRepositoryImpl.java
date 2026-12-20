package com.pm.core.repository.impl;

import com.pm.core.model.entity.HistoryLogEntry;
import com.pm.core.repository.PmHistoryLogRepository;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

@Repository
public class PmHistoryLogRepositoryImpl implements PmHistoryLogRepository {

    private static final String INSERT_SQL = """
            INSERT INTO tbl_pm_history_log (task_id, step_name, status, error_message, created_at)
            VALUES (?, ?, ?, ?, NOW())
            """;

    private final JdbcTemplate jdbcTemplate;

    public PmHistoryLogRepositoryImpl(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void batchInsert(List<HistoryLogEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                HistoryLogEntry entry = entries.get(i);
                ps.setLong(1, entry.taskId());
                ps.setString(2, entry.stepName());
                ps.setString(3, entry.status());
                if (entry.errorMessage() == null) {
                    ps.setNull(4, Types.VARCHAR);
                } else {
                    ps.setString(4, entry.errorMessage());
                }
            }

            @Override
            public int getBatchSize() {
                return entries.size();
            }
        });
    }
}
