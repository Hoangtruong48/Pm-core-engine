FROM alpine:3.20

RUN apk add --no-cache openssh-server openssh-sftp-server shadow netcat-openbsd \
    && adduser -D -s /sbin/nologin pmuser \
    && echo "pmuser:pmpass" | chpasswd \
    && ssh-keygen -A \
    && mkdir -p /home/pmuser/upload /home/pmuser/upload/done \
    && chown root:root /home/pmuser \
    && chmod 755 /home/pmuser \
    && chown -R pmuser:pmuser /home/pmuser/upload \
    && chmod -R 775 /home/pmuser/upload

COPY sshd_config /etc/ssh/sshd_config
COPY entrypoint.sh /entrypoint.sh

RUN sed -i 's/\r$//' /etc/ssh/sshd_config \
    && sed -i 's/\r$//' /entrypoint.sh \
    && chmod +x /entrypoint.sh

EXPOSE 22

ENTRYPOINT ["/entrypoint.sh"]
