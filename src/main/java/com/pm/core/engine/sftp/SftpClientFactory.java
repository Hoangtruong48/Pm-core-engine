package com.pm.core.engine.sftp;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import com.jcraft.jsch.Session;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.payload.SftpServerKey;
import org.apache.commons.pool2.BaseKeyedPooledObjectFactory;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;

import java.util.Properties;

public class SftpClientFactory extends BaseKeyedPooledObjectFactory<SftpServerKey, PooledSftpClient> {

    private final PmEngineProperties.SftpProperties sftpProperties;

    public SftpClientFactory(PmEngineProperties.SftpProperties sftpProperties) {
        this.sftpProperties = sftpProperties;
    }

    @Override
    public PooledSftpClient create(SftpServerKey key) throws Exception {
        JSch jsch = new JSch();
        Session session = null;
        ChannelSftp channel = null;
        try {
            session = jsch.getSession(sftpProperties.username(), key.host(), key.port());
            session.setPassword(sftpProperties.password());

            Properties config = new Properties();
            config.put("StrictHostKeyChecking", "no");
            config.put("PreferredAuthentications", "password");
            session.setConfig(config);

            session.setTimeout(sftpProperties.readTimeoutMs());
            session.setServerAliveInterval(sftpProperties.serverAliveIntervalMs());
            session.connect(sftpProperties.connectTimeoutMs());

            channel = (ChannelSftp) session.openChannel("sftp");
            channel.connect(sftpProperties.connectTimeoutMs());

            return new PooledSftpClient(session, channel);
        } catch (Exception ex) {
            try {
                if (channel != null && channel.isConnected()) {
                    channel.disconnect();
                }
            } catch (Exception ignored) {
                // preserve original create exception
            }
            try {
                if (session != null && session.isConnected()) {
                    session.disconnect();
                }
            } catch (Exception ignored) {
                // preserve original create exception
            }
            throw ex;
        }
    }

    @Override
    public PooledObject<PooledSftpClient> wrap(PooledSftpClient client) {
        return new DefaultPooledObject<>(client);
    }

    @Override
    public boolean validateObject(SftpServerKey key, PooledObject<PooledSftpClient> pooledObject) {
        PooledSftpClient client = pooledObject.getObject();
        return client != null && client.probe();
    }

    @Override
    public void destroyObject(SftpServerKey key, PooledObject<PooledSftpClient> pooledObject) {
        PooledSftpClient client = pooledObject.getObject();
        if (client != null) {
            client.closeQuietly();
        }
    }
}
