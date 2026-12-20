package com.pm.core.engine.writer;

import com.pm.core.model.entity.KpiRecord;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class PostgresBatchProcessor {

    public static final Comparator<KpiRecord> PK_COMPARATOR = Comparator
            .comparingInt(KpiRecord::cellId)
            .thenComparingLong(KpiRecord::ropTime)
            .thenComparingLong(KpiRecord::taskId);

    public record PreparedBatch(
            int counterGroupId,
            List<KpiRecord> dbRecords,
            List<KpiRecord> kafkaRecords,
            Map<Long, Integer> originalCountByTaskId
    ) {
    }

    private PostgresBatchProcessor() {
    }

    public static List<PreparedBatch> prepareBatches(List<KpiRecord> drainedRecords, int maxBatchSize) {
        if (drainedRecords == null || drainedRecords.isEmpty()) {
            return List.of();
        }
        int effectiveBatchSize = Math.max(1, maxBatchSize);

        // 1. Group by counter_group_id
        Map<Integer, List<KpiRecord>> byGroup = new LinkedHashMap<>();
        for (KpiRecord record : drainedRecords) {
            byGroup.computeIfAbsent(record.counterGroupId(), k -> new ArrayList<>()).add(record);
        }

        List<PreparedBatch> result = new ArrayList<>();
        for (Map.Entry<Integer, List<KpiRecord>> entry : byGroup.entrySet()) {
            int counterGroupId = entry.getKey();
            List<KpiRecord> groupRecords = entry.getValue();

            // 2. Sort in RAM by Composite PK (cellId, ropTime) to maximize B-Tree page locality
            groupRecords.sort(PK_COMPARATOR);

            // 3. Slice into batches of at most maxBatchSize
            for (int start = 0; start < groupRecords.size(); start += effectiveBatchSize) {
                int end = Math.min(start + effectiveBatchSize, groupRecords.size());
                List<KpiRecord> slice = groupRecords.subList(start, end);

                Map<Long, Integer> originalCounts = new LinkedHashMap<>();
                List<KpiRecord> deduped = new ArrayList<>(slice.size());

                // 4. Count original records per taskId and deduplicate adjacent identical (cellId, ropTime)
                //    to prevent PostgreSQL "ON CONFLICT DO UPDATE command cannot affect row a second time"
                KpiRecord prev = null;
                for (KpiRecord current : slice) {
                    originalCounts.merge(current.taskId(), 1, Integer::sum);
                    if (prev != null && prev.cellId() == current.cellId() && prev.ropTime() == current.ropTime()) {
                        deduped.set(deduped.size() - 1, current);
                    } else {
                        deduped.add(current);
                    }
                    prev = current;
                }

                result.add(new PreparedBatch(counterGroupId, deduped, deduped, originalCounts));
            }
        }
        return result;
    }
}
