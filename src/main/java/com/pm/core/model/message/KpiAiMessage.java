package com.pm.core.model.message;

import java.util.Map;

public record KpiAiMessage(
        long taskId,
        String stationId,
        int counterGroupId,
        int cellId,
        long ropTime,
        Map<String, Integer> counters
) {
}
