package com.pm.core.engine.sftp;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.SftpException;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.payload.SftpServerKey;
import org.apache.commons.pool2.impl.GenericKeyedObjectPool;
import org.apache.commons.pool2.impl.GenericKeyedObjectPoolConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class SftpClientPool implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(SftpClientPool.class);

    @FunctionalInterface
    public interface SftpOperation<T> {
        T apply(ChannelSftp channel) throws Exception;
    }

    private final GenericKeyedObjectPool<SftpServerKey, PooledSftpClient> pool;

    public SftpClientPool(PmEngineProperties properties) {
        PmEngineProperties.SftpProperties sftp = properties.sftp();
        PmEngineProperties.SftpPoolProperties poolProps = sftp.pool();

        GenericKeyedObjectPoolConfig<PooledSftpClient> config = new GenericKeyedObjectPoolConfig<>();
        config.setMaxTotalPerKey(poolProps.maxTotalPerKey());
        config.setMaxIdlePerKey(poolProps.maxIdlePerKey());
        config.setMinIdlePerKey(poolProps.minIdlePerKey());
        config.setMaxTotal(poolProps.maxTotal());
        config.setMaxWait(Duration.ofMillis(poolProps.maxWaitMs()));
        config.setBlockWhenExhausted(true);
        config.setTestOnBorrow(true);
        config.setTestWhileIdle(true);
        config.setTimeBetweenEvictionRuns(Duration.ofMillis(poolProps.evictionIntervalMs()));
        config.setMinEvictableIdleDuration(Duration.ofMillis(poolProps.minEvictableIdleMs()));
        config.setJmxEnabled(false);

        this.pool = new GenericKeyedObjectPool<>(new SftpClientFactory(sftp), config);
    }

    public <T> T execute(SftpServerKey key, SftpOperation<T> operation) throws Exception {
        PooledSftpClient client = pool.borrowObject(key);
        boolean invalidate = false;
        try {
            return operation.apply(client.channel());
        } catch (SftpException ex) {
            if (!client.isConnected() || isTransportFailure(ex)) {
                invalidate = true;
            }
            throw ex;
        } catch (Throwable ex) {
            invalidate = true;
            throw ex;
        } finally {
            if (invalidate) {
                invalidateQuietly(key, client);
            } else {
                returnClient(key, client);
            }
        }
    }

    public PooledSftpClient borrowClient(SftpServerKey key) throws Exception {
        return pool.borrowObject(key);
    }

    public void returnClient(SftpServerKey key, PooledSftpClient client) {
        if (client == null) {
            return;
        }
        try {
            pool.returnObject(key, client);
        } catch (Exception ex) {
            log.warn("Failed to return SFTP client for {} — closing quietly: {}", key, ex.getMessage());
            client.closeQuietly();
        }
    }

    public void invalidateQuietly(SftpServerKey key, PooledSftpClient client) {
        if (client == null) {
            return;
        }
        try {
            pool.invalidateObject(key, client);
        } catch (Exception ex) {
            log.warn("Failed to invalidate SFTP client for {}: {}", key, ex.getMessage());
            client.closeQuietly();
        }
    }

    public static boolean isTransportFailure(SftpException ex) {
        return ex.id != ChannelSftp.SSH_FX_NO_SUCH_FILE
                && ex.id != ChannelSftp.SSH_FX_PERMISSION_DENIED
                && ex.id != ChannelSftp.SSH_FX_FAILURE;
    }

    @Override
    public void close() {
        if (!pool.isClosed()) {
            log.info("Closing SftpClientPool (active={}, idle={})", pool.getNumActive(), pool.getNumIdle());
            pool.close();
        }
    }
}
