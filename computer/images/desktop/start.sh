#!/bin/sh
set -eu
umask 077
export XDG_RUNTIME_DIR=/tmp/lamp-xdg
export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
workspace="$HOME/workspace"
test ! -L "$workspace/browser-profile"
mkdir -p "$XDG_RUNTIME_DIR" "$HOME/.cache" "$workspace/browser-profile"
Xvfb "$DISPLAY" -screen 0 1280x800x24 -nolisten tcp &
for i in $(seq 1 100); do [ -S /tmp/.X11-unix/X1 ] && break; sleep 0.05; done
dbus-daemon --session --nofork --nopidfile --address="$DBUS_SESSION_BUS_ADDRESS" &
for i in $(seq 1 20); do [ -S "$XDG_RUNTIME_DIR/bus" ] && break; sleep 0.05; done
openbox >/dev/null 2>&1 &
# Each listener accepts connections only from the in-container stream bridge.
x11vnc -localhost -listen 127.0.0.1 -no6 -nopw -forever -shared -display "$DISPLAY" -rfbport 5901 -viewonly -quiet >/dev/null 2>&1 &
x11vnc -localhost -listen 127.0.0.1 -no6 -nopw -forever -shared -display "$DISPLAY" -rfbport 5900 -quiet >/dev/null 2>&1 &
# Reserve PID headroom for sibling shell and skill jobs in the same container.
export LP_NUM_THREADS=2
exec chromium --no-sandbox --disable-dev-shm-usage --no-first-run --disable-background-networking \
  --renderer-process-limit=4 --num-raster-threads=2 \
  --remote-debugging-address=127.0.0.1 --remote-debugging-port=9222 \
  --user-data-dir="$workspace/browser-profile" about:blank
