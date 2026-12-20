package com.pm.core.controller;

import com.pm.core.dto.response.VerificationResult;
import com.pm.core.dto.response.VerificationSummaryResponse;
import com.pm.core.service.VerificationService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/verify")
public class VerificationTestController {

    private final VerificationService verificationService;

    public VerificationTestController(VerificationService verificationService) {
        this.verificationService = verificationService;
    }

    @PostMapping("/parser")
    public VerificationResult verifyParser() {
        return verificationService.verifyParser();
    }

    @PostMapping("/tracker")
    public VerificationResult verifyTracker() {
        return verificationService.verifyTracker();
    }

    @PostMapping("/pk-sort")
    public VerificationResult verifyPkSort() {
        return verificationService.verifyPkSort();
    }

    @PostMapping("/sql-registry")
    public VerificationResult verifySqlRegistry() {
        return verificationService.verifySqlRegistry();
    }

    @PostMapping("/partition-job")
    public VerificationResult verifyPartitionJob() {
        return verificationService.verifyPartitionJob();
    }

    @PostMapping("/postgres-flow")
    public VerificationResult verifyPostgresFlow() {
        return verificationService.verifyPostgresFlow();
    }

    @PostMapping("/run-all")
    public VerificationSummaryResponse runAllVerifications() {
        return verificationService.runAllVerifications();
    }
}
