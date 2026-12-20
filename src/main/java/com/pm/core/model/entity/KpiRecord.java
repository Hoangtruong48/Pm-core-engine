package com.pm.core.model.entity;

import com.pm.core.model.message.KpiAiMessage;

import java.util.LinkedHashMap;
import java.util.Map;

public record KpiRecord(
        long taskId,
        String stationId,
        int counterGroupId,
        int cellId,
        long ropTime,
        int c1,
        int c2,
        int c3,
        short c4,
        short c5
) {
    public KpiAiMessage toKpiAiMessage() {
        Map<String, Integer> counters = new LinkedHashMap<>(8);
        counters.put("c1", c1);
        counters.put("c2", c2);
        counters.put("c3", c3);
        counters.put("c4", (int) c4);
        counters.put("c5", (int) c5);
        return new KpiAiMessage(taskId, stationId, counterGroupId, cellId, ropTime, counters);
    }
}
