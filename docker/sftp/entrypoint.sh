#!/bin/sh
set -e

mkdir -p /home/pmuser/upload /home/pmuser/upload/done

# OpenSSH ChrootDirectory strictly requires root:root ownership and 755 permissions on chroot root
chown root:root /home/pmuser
chmod 755 /home/pmuser

# Grant pmuser full read/write/delete/rename permissions inside /upload and /upload/done
chown -R pmuser:pmuser /home/pmuser/upload
chmod -R 775 /home/pmuser/upload

exec /usr/sbin/sshd -D -e
