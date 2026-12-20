package com.pm.core.controller;

import com.pm.core.dto.request.NotifyBatchRequest;
import com.pm.core.dto.response.MockUploadResponse;
import com.pm.core.dto.response.NotifyBatchResponse;
import com.pm.core.service.MockTestService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/test")
public class TestController {

    private final MockTestService mockTestService;

    public TestController(MockTestService mockTestService) {
        this.mockTestService = mockTestService;
    }

    @PostMapping("/sftp/mock-upload")
    public MockUploadResponse mockUploadToSftp(
            @RequestParam(defaultValue = "10") int fileCount,
            @RequestParam(defaultValue = "1000") int recordsPerFile,
            @RequestParam(defaultValue = "true") boolean gzip
    ) throws Exception {
        return mockTestService.mockUploadToSftp(fileCount, recordsPerFile, gzip);
    }

    @PostMapping("/notify-ready/batch")
    public NotifyBatchResponse publishNotifyReadyBatch(
            @RequestParam(defaultValue = "1000") int count,
            @RequestParam(defaultValue = "false") boolean padMissing,
            @RequestBody(required = false) NotifyBatchRequest request
    ) throws Exception {
        return mockTestService.publishNotifyReadyBatch(count, padMissing, request);
    }
}
