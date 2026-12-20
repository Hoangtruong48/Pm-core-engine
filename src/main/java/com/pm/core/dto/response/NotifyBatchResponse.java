package com.pm.core.dto.response;

import java.util.List;

public record NotifyBatchResponse(
        int sentCount,
        String topic,
        long elapsedMs,
        List<String> sampleMessageIds
) {
}
