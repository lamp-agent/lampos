#!/bin/sh
# First boot of the local, single-replica Compose profile. Persist workload
# identities across container replacements. Never source an env file as code.
set -eu
umask 077
state=/app/var/identity
if [ ! -d "$state" ]; then
    stage=$(mktemp -d /app/var/.init.XXXXXX)
    lampd init --provider loopback --output-dir "$stage" >/dev/null
    mv "$stage" "$state"
fi
export LAMP_IDENTITY_JWKS_FILE="$state/keys/jwks.json"
export LAMP_GATEWAY_SIGNING_KEY_FILE="$state/keys/gateway.json"
export LAMP_RUNTIME_SIGNING_KEY_FILE="$state/keys/runtime.json"
export LAMP_REALTIME_SIGNING_KEY_FILE="$state/keys/realtime.json"
: "${LAMP_PERSONAL_BOOTSTRAP_TOKEN:=$(sed -n 's/^LAMP_PERSONAL_BOOTSTRAP_TOKEN=//p' "$state/.env")}"
: "${LAMP_CALL_SIGNING_KEY:=$(sed -n 's/^LAMP_CALL_SIGNING_KEY=//p' "$state/.env")}"
: "${LAMP_REASONING_KEYS:=$(sed -n "s/^LAMP_REASONING_KEYS='\(.*\)'$/\1/p" "$state/.env")}"
: "${LAMP_ENVELOPE_KEYS:=$(sed -n "s/^LAMP_ENVELOPE_KEYS='\(.*\)'$/\1/p" "$state/.env")}"
export LAMP_PERSONAL_BOOTSTRAP_TOKEN LAMP_CALL_SIGNING_KEY LAMP_REASONING_KEYS LAMP_ENVELOPE_KEYS
# Next proxies WebSocket upgrades with the internal upstream Host. Match the
# browser's public origin exactly, including a Personal profile's saved port.
# Port zero asks Docker to allocate later. It isn't a usable browser origin.
if [ -z "${LAMP_WORKBENCH_ORIGIN:-}" ] && [ "${LAMP_WEB_PORT:-0}" != 0 ]; then
    export LAMP_WORKBENCH_ORIGIN="http://127.0.0.1:$LAMP_WEB_PORT"
fi
case "${LAMP_EMBED_EVOLUTION:-0}" in
    0) ;;
    1) set -- "$@" --evolution ;;
    *) echo 'LAMP_EMBED_EVOLUTION must be 0 or 1' >&2; exit 1 ;;
esac
case "${LAMP_DEMO_MODE:-0}" in
    0) ;;
    1)
        echo 'LampOS demo uses deterministic loopback responses. No model requests are sent.' >&2
        if [ "${LAMP_EMBED_EVOLUTION:-0}" = 1 ]; then
            exec lampd --config "$state/lamp.compose.yaml" --roles=all --evolution
        fi
        exec lampd --config "$state/lamp.compose.yaml" --roles=all
        ;;
    *) echo 'LAMP_DEMO_MODE must be 0 or 1' >&2; exit 1 ;;
esac
exec lampd "$@"
