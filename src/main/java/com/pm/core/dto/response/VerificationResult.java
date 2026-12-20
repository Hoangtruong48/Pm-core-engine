package com.pm.core.dto.response;

import java.util.Map;

public record VerificationResult(
        String testName,
        String status,
        long durationMs,
        Map<String, Object> details,
        String errorMessage
) {
    public static VerificationResult pass(String testName, long durationMs, Map<String, Object> details) {
        return new VerificationResult(testName, "PASS", durationMs, details, null);
    }

    public static VerificationResult fail(String testName, long durationMs, Map<String, Object> details, String errorMessage) {
        return new VerificationResult(testName, "FAIL", durationMs, details, errorMessage);
    }
}
