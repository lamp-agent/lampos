#!/bin/sh
# Runs once in the private network namespace of the managed egress proxy.
set -eu
rate=${LAMP_EGRESS_BPS:?missing egress bandwidth ceiling}
case "$rate" in *[!0-9]*|'') exit 1 ;; esac
[ "$rate" -ge 8000 ] && [ "$rate" -le 100000000000 ] || exit 1
set -- /sys/class/net/*
[ "$#" = 2 ] && [ -d /sys/class/net/eth0 ] && [ -d /sys/class/net/lo ] || exit 1
# Give the token bucket one 10ms scheduling interval, with room for one frame.
burst=$((rate / 800))
[ "$burst" -ge 16384 ] || burst=16384
tc qdisc replace dev eth0 root tbf rate "${rate}bit" burst "$burst" latency 100ms
# The service starts only after the kernel acknowledged the shaper. Discard
# the setup capabilities before opening its socket or parsing guest requests.
export LAMP_AUDIT_DIR=/var/log/lamp-egress
exec setpriv --bounding-set=-all --inh-caps=-all --ambient-caps=-all --no-new-privs /usr/local/bin/lamp-guest-relay egress

