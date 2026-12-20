package com.pm.core.dto.response;

import java.util.List;

public record MockUploadResponse(
        int uploadedCount,
        int recordsPerFile,
        boolean gzip,
        long elapsedMs,
        List<String> remoteFilePaths
) {
}
