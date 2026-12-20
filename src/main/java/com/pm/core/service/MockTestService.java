package com.pm.core.service;

import com.pm.core.dto.request.NotifyBatchRequest;
import com.pm.core.dto.response.MockUploadResponse;
import com.pm.core.dto.response.NotifyBatchResponse;

public interface MockTestService {

    MockUploadResponse mockUploadToSftp(int fileCount, int recordsPerFile, boolean gzip) throws Exception;

    NotifyBatchResponse publishNotifyReadyBatch(int count, boolean padMissing, NotifyBatchRequest request) throws Exception;
}
