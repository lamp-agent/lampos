#!/bin/sh
set -eu
umask 077
test "$(id -u)" = 1000
export DISPLAY=:1
HOME="$(mktemp -d /tmp/lamp-desktop.XXXXXX)"
export HOME XDG_RUNTIME_DIR=/tmp/lamp-xdg
export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
mkdir -m 0700 -p "$XDG_RUNTIME_DIR"
Xvfb "$DISPLAY" -screen 0 1600x900x24 -nolisten tcp &
for i in $(seq 1 100); do [ -S /tmp/.X11-unix/X1 ] && break; sleep 0.05; done
test -S /tmp/.X11-unix/X1
dbus-daemon --session --nofork --nopidfile --address="$DBUS_SESSION_BUS_ADDRESS" &
for i in $(seq 1 20); do [ -S "$XDG_RUNTIME_DIR/bus" ] && break; sleep 0.05; done
openbox >/dev/null 2>&1 &
for port in 5900 5901; do
    set --
    if [ "$port" = 5901 ]; then set -- -viewonly; fi
    x11vnc -localhost -listen 127.0.0.1 -no6 -nopw -forever -shared -display "$DISPLAY" -rfbport "$port" "$@" -quiet >/dev/null 2>&1 &
done
set --
if [ "${LAMP_GUEST_DESKTOP_ISOLATED:-}" = 1 ]; then set -- --no-sandbox; fi
if [ "${LAMP_GUEST_FILTERED_EGRESS:-}" = 1 ]; then
    set -- "$@" "--proxy-server=${HTTPS_PROXY:?missing guest loopback proxy}"
    if [ -n "${LAMP_GUEST_EGRESS_SPKI:-}" ]; then
        set -- "$@" "--ignore-certificate-errors-spki-list=$LAMP_GUEST_EGRESS_SPKI"
    fi
fi
# Bound the software rasterizer's threads on high-core-count Docker hosts.
# The guest's PID budget also serves the user's terminal and skills.
export LP_NUM_THREADS=2
exec /usr/local/bin/chromium "$@" --no-first-run --disable-background-networking --disable-dev-shm-usage \
    --renderer-process-limit=4 --num-raster-threads=2 \
    --remote-debugging-address=127.0.0.1 --remote-debugging-port=9222 \
    --user-data-dir=/home/lamp/workspace/browser-profile about:blank
