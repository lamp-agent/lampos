#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="${1:-$(pwd)}"
GATEWAY_URL="${LAMPOS_URL:-http://127.0.0.1:8080}"

echo "Pairing local workspace: ${REPO_DIR} -> ${GATEWAY_URL}"
lamp-edge login --gateway "${GATEWAY_URL}"

echo "Starting controlled Edge mount (write + approved commands + localhost:3000,5173 preview)"
exec lamp-edge up \
  --workspace "${REPO_DIR}" \
  --alias repo \
  --allow-write \
  --allow-exec \
  --allow-preview-ports "3000,5173"
