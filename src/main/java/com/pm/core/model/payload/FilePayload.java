package com.pm.core.model.payload;

import com.pm.core.model.entity.PmTask;

public record FilePayload(
        PmTask task,
        byte[] content
) {
}
