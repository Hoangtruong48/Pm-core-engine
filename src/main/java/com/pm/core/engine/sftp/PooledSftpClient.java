package com.pm.core.engine.sftp;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpException;

public class PooledSftpClient {

    private final Session session;
    private final ChannelSftp channel;

    public PooledSftpClient(Session session, ChannelSftp channel) {
        this.session = session;
        this.channel = channel;
    }

    public Session session() {
        return session;
    }

    public ChannelSftp channel() {
        return channel;
    }

    public boolean isConnected() {
        return session != null
                && session.isConnected()
                && channel != null
                && channel.isConnected()
                && !channel.isClosed();
    }

    public boolean probe() {
        if (!isConnected()) {
            return false;
        }
        try {
            channel.pwd();
            return true;
        } catch (SftpException ex) {
            return false;
        }
    }

    public void closeQuietly() {
        try {
            if (channel != null && channel.isConnected()) {
                channel.disconnect();
            }
        } catch (Exception ignored) {
            // ignore disconnect error
        }
        try {
            if (session != null && session.isConnected()) {
                session.disconnect();
            }
        } catch (Exception ignored) {
            // ignore disconnect error
        }
    }
}
