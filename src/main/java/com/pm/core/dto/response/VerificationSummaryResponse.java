package com.pm.core.dto.response;

import java.util.List;

public record VerificationSummaryResponse(
        String overallStatus,
        int totalTests,
        int passedTests,
        int failedTests,
        long totalDurationMs,
        List<VerificationResult> results
) {
}
