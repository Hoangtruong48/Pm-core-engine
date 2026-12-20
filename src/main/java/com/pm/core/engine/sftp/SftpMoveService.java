package com.pm.core.engine.sftp;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.SftpException;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.entity.PmTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class SftpMoveService {

    private static final Logger log = LoggerFactory.getLogger(SftpMoveService.class);

    private final SftpClientPool sftpClientPool;
    private final String doneDir;

    public SftpMoveService(SftpClientPool sftpClientPool, PmEngineProperties properties) {
        this.sftpClientPool = sftpClientPool;
        this.doneDir = normalizeDir(properties.sftp().doneDir());
    }

    public void moveToDone(PmTask task) throws Exception {
        String sourcePath = task.remoteFilePath();
        String targetPath = buildDoneFilePath(sourcePath);

        sftpClientPool.execute(task.serverKey(), channel -> {
            try {
                channel.rename(sourcePath, targetPath);
                log.debug("Moved SFTP file {} -> {} for taskId={}", sourcePath, targetPath, task.id());
                return null;
            } catch (SftpException ex) {
                if (ex.id == ChannelSftp.SSH_FX_NO_SUCH_FILE) {
                    if (exists(channel, targetPath)) {
                        log.warn(
                                "Source file {} not found for taskId={}, but target {} already exists in done — treating as idempotent move",
                                sourcePath, task.id(), targetPath
                        );
                        return null;
                    }
                    throw ex;
                }
                if (ex.id == ChannelSftp.SSH_FX_FAILURE && exists(channel, sourcePath) && exists(channel, targetPath)) {
                    log.warn(
                            "Target file {} already exists during rename for taskId={} — removing existing target and retrying rename",
                            targetPath, task.id()
                    );
                    channel.rm(targetPath);
                    channel.rename(sourcePath, targetPath);
                    return null;
                }
                throw ex;
            }
        });
    }

    public String buildDoneFilePath(String remoteFilePath) {
        int lastSlash = remoteFilePath.lastIndexOf('/');
        String fileName = lastSlash >= 0 ? remoteFilePath.substring(lastSlash + 1) : remoteFilePath;
        return doneDir + "/" + fileName;
    }

    public static boolean exists(ChannelSftp channel, String path) {
        try {
            channel.lstat(path);
            return true;
        } catch (SftpException ex) {
            return false;
        }
    }

    private static String normalizeDir(String dir) {
        if (dir == null || dir.isBlank()) {
            return "/upload/done";
        }
        String trimmed = dir.trim();
        while (trimmed.length() > 1 && trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
