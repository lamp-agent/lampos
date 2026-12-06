#!/bin/sh
# Firecracker kernel init on a read-only trusted rootfs. Docker starts guestd directly.
set -eu
export PATH=/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
umask 077
[ "$$" -eq 1 ]
if [ ! -r /proc/self/mountinfo ]; then mount -t proc -o nodev,noexec,nosuid proc /proc; fi
[ "$(findmnt -rn -M /proc -o FSTYPE)" = proc ]
if mountpoint -q /dev; then
    [ "$(findmnt -rn -M /dev -o FSTYPE)" = devtmpfs ]
else
    mount -t devtmpfs -o nosuid,mode=0755 devtmpfs /dev
fi
mount -t sysfs -o nodev,noexec,nosuid sysfs /sys
mkdir -p /dev/pts
mount -t devpts -o nosuid,noexec,gid=5,mode=0620 devpts /dev/pts
mount -t tmpfs -o nodev,nosuid,noexec,mode=0755,size=16m tmpfs /run
mount -t tmpfs -o nodev,nosuid,mode=1777,size=64m tmpfs /tmp
mount -t tmpfs -o exec,nodev,nosuid,mode=0755,uid=0,gid=0,size=64m tmpfs /opt/lamp/skills
export LAMP_GUEST_SKILL_DIR=/opt/lamp/skills
mkdir -p /run/lamp/config /dev/shm
mount -t tmpfs -o nodev,nosuid,noexec,mode=1777,size=64m tmpfs /dev/shm
mount -t ext4 -o ro,nodev,nosuid,noexec /dev/vdc /run/lamp/config
cfg=/run/lamp/config
pids="$(cat "$cfg/max_pids")"
quota="$(cat "$cfg/workspace_quota_mb")"
case "$pids" in ""|*[!0-9]*) exit 1;; esac
case "$quota" in ""|*[!0-9]*) exit 1;; esac
[ "$pids" -ge 8 ] && [ "$pids" -le 8192 ] || exit 1
[ "$quota" -ge 1 ] && [ "$quota" -le 1048576 ] || exit 1
[ "$(blockdev --getsize64 /dev/vdb)" -le "$((quota * 1048576))" ]
export LAMP_GUEST_INSTANCE="$(cat "$cfg/instance")"
export LAMP_GUEST_DISK_ID="$(cat "$cfg/disk_id")"
[ -n "$LAMP_GUEST_DISK_ID" ]
[ -n "$LAMP_GUEST_INSTANCE" ] && [ -s "$cfg/token" ] || exit 1
[ "$(stat -c '%u:%a' "$cfg/token")" = "0:400" ]
mount -t cgroup2 -o nosuid,noexec,nodev cgroup2 /sys/fs/cgroup
echo '+pids' > /sys/fs/cgroup/cgroup.subtree_control
mkdir -m 0755 /sys/fs/cgroup/lamp
echo "$pids" > /sys/fs/cgroup/lamp/pids.max
echo "$$" > /sys/fs/cgroup/lamp/cgroup.procs
[ "$(cat /sys/fs/cgroup/lamp/pids.max)" = "$pids" ]
grep -qx '0::/lamp' /proc/self/cgroup
mount -t ext4 -o nodev,nosuid /dev/vdb /home/lamp
chown 0:0 /home/lamp
chmod 0755 /home/lamp
for d in /home/lamp/workspace /home/lamp/.lamp-state; do [ ! -L "$d" ]; done
install -d -m 0700 -o 0 -g 0 /home/lamp/.lamp-state
install -d -m 0700 -o 1000 -g 1000 /home/lamp/workspace
export LAMP_GUEST_LISTEN=vsock:17381 LAMP_GUEST_WORKSPACE=/home/lamp/workspace
export LAMP_GUEST_STATE_DIR=/home/lamp/.lamp-state LAMP_GUEST_TOKEN_FILE="$cfg/token"
export LAMP_AUDIT_DIR=/home/lamp/.lamp-state/audit
export LAMP_GUEST_QUOTA_BYTES="$((quota * 1048576))"
export LAMP_GUEST_FS_FREEZE=1
# Older offline config drives predate the mode file.
mode=none
if [ -e "$cfg/egress_mode" ]; then mode="$(cat "$cfg/egress_mode")"; fi
case "$mode" in
    filtered)
        [ -f "$cfg/egress_trust.pem" ] || exit 1
        ip link set dev lo up
        export LAMP_GUEST_FILTERED_EGRESS=1 LAMP_GUEST_EGRESS_TRANSPORT=vsock
        ;;
    none) ;;
    *) exit 1 ;;
esac
if [ -x /usr/local/bin/lamp-desktop-start ]; then
    # CDP and VNC use loopback inside the microVM; no routed NIC is attached.
    ip link set dev lo up
    install -d -m 1777 -o 0 -g 0 /tmp/.X11-unix
    export LAMP_GUEST_DESKTOP_START=/usr/local/bin/lamp-desktop-start LAMP_GUEST_BROWSER_URL=http://127.0.0.1:9222
fi
cd /home/lamp/workspace
exec /usr/local/bin/lamp-guestd
