package com.pm.core.dto.request;

import java.util.List;

public record NotifyBatchRequest(
        List<String> remoteFilePaths
) {
}
