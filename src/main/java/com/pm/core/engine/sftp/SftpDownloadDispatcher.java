package com.pm.core.engine.sftp;

import com.pm.core.model.entity.PmTask;

import java.time.Duration;
import java.util.List;

public interface SftpDownloadDispatcher {

    void start();

    void shutdownAndAwait(Duration timeout);

    void dispatch(List<PmTask> tasks);

    int getPendingTaskCount();
}
