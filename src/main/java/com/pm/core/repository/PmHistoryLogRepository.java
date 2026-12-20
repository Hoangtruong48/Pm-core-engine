package com.pm.core.repository;

import com.pm.core.model.entity.HistoryLogEntry;

import java.util.List;

public interface PmHistoryLogRepository {

    void batchInsert(List<HistoryLogEntry> entries);
}
