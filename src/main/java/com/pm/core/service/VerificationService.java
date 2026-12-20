package com.pm.core.service;

import com.pm.core.dto.response.VerificationResult;
import com.pm.core.dto.response.VerificationSummaryResponse;

public interface VerificationService {

    VerificationResult verifyParser();

    VerificationResult verifyTracker();

    VerificationResult verifyPkSort();

    VerificationResult verifySqlRegistry();

    VerificationResult verifyPartitionJob();

    VerificationResult verifyPostgresFlow();

    VerificationSummaryResponse runAllVerifications();
}
