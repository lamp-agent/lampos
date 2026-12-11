#!/usr/bin/env bash
# Use a disposable Linux Docker host. All deletion is scoped to this run's UUID.
set -euo pipefail
scenario=${1:?pass computer or distributed}
case "$scenario" in computer|distributed) ;; *) exit 64;; esac
cd "$(dirname "$0")/../.."
root=$PWD
work=$(mktemp -d)
run_id="lampci-$(cat /proc/sys/kernel/random/uuid)"
compose=(docker compose --project-name "$run_id" -f deploy/docker-compose.infra.yml)
services=()
hands_pid=''
infra_started=0

cleanup() {
  status=$?
  trap - EXIT INT TERM
  set +e
  if [[ -n "$hands_pid" ]]; then
    kill -TERM "$hands_pid" 2>/dev/null
    wait "$hands_pid" 2>/dev/null
  fi
  if [[ "$status" != 0 ]]; then
    if [[ -s "$work/hands.log" ]]; then tail -40 "$work/hands.log"; fi
    for service in "${services[@]}"; do
      echo "=== container logs: $service ===" >&2
      docker logs --tail 60 "$service" 2>&1 || true
    done
    if ((infra_started)); then
      echo "=== compose logs: postgres valkey ===" >&2
      "${compose[@]}" logs --tail 40 postgres valkey 2>&1 || true
    fi
  fi
  for service in "${services[@]}"; do docker rm -f "$service" >/dev/null 2>&1; done
  if [[ "$scenario" == computer ]]; then
    docker ps -aq --filter "label=ai.lamp.hands.host=$run_id" | xargs -r docker rm -f >/dev/null
    docker volume ls -q --filter "label=ai.lamp.hands.host=$run_id" | xargs -r docker volume rm >/dev/null
    docker image rm "$run_id-worker" "$run_id-desktop" >/dev/null 2>&1
  fi
  if ((infra_started)); then "${compose[@]}" down --volumes --remove-orphans --rmi local; fi
  rm -rf -- "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

wait_http() {
  local target=$1
  local -a check=(curl --noproxy '*' --max-time 2 -fsS -o /dev/null)
  if [[ -n "${2:-}" ]]; then
    check=(docker exec "$2" wget -q -T 2 -O /dev/null)
  fi
  for _ in {1..70}; do
    if "${check[@]}" "$target" 2>/dev/null; then return; fi
    if [[ -n "${3:-}" ]] && [[ "$(docker inspect -f '{{.State.Running}}' "$3" 2>/dev/null || true)" == "false" ]]; then
      echo "Container $3 exited before becoming ready at $target" >&2
      return 1
    fi
    sleep 1
  done
  echo "Local service did not become ready at $target" >&2
  return 1
}

export CGO_ENABLED=0
if [[ "$scenario" == computer ]]; then
  docker build -t "$run_id-worker" -f computer/images/worker/Dockerfile computer/images
  docker build -t "$run_id-desktop" -f computer/images/desktop/Dockerfile .
  go build -o "$work/lamp-computerd" ./cmd/lamp-computerd
  go build -o "$work/bundle-publisher" ./deploy/tests/phase3_bundle
  export LAMP_SMOKE_BUNDLE_PUBLISHER="$work/bundle-publisher" LAMP_SKILL_BUNDLE_DIR="$work/cas"
  export LAMP_HANDS_TOKEN="$(openssl rand -hex 32)" LAMP_HANDS_LOCK_DIR="$work"
  "$work/lamp-computerd" -driver docker -dev-bearer -dev-personal-volume -job-dir "$work/jobs" -listen 127.0.0.1:18092 -host-id "$run_id" -workers 1 \
    -worker-image "$run_id-worker" -desktop-image "$run_id-desktop" >"$work/hands.log" 2>&1 &
  hands_pid=$!
  wait_http http://127.0.0.1:18092/healthz
  python3 deploy/tests/phase3_smoke.py computer
  CGO_ENABLED=1 LAMP_TEST_HANDS_DOCKER=1 LAMP_TEST_HANDS_WORKER_IMAGE="$run_id-worker" \
    LAMP_TEST_HANDS_DESKTOP_IMAGE="$run_id-desktop" go test -race -count=1 -v \
    ./computer/hands ./benchmarks/adapters/osworld -run '^TestDocker'
  exit
fi

# Only the computer job's controller gets Docker access. Brain, edge and the
# model fixture run as nonroot with an immutable filesystem and no host socket.
export LAMP_POSTGRES_PASSWORD="$(openssl rand -hex 16)" LAMP_MINIO_USER=lampci
export LAMP_MINIO_PASSWORD="$(openssl rand -hex 32)"
export LAMP_POSTGRES_DSN="postgres://lamp:$LAMP_POSTGRES_PASSWORD@postgres:5432/lamp?sslmode=disable"
export LAMP_VALKEY_URL="redis://valkey:6379/0"
export LAMP_SMOKE_LOGIN="$(openssl rand -hex 32)"
export LAMP_CALL_SIGNING_KEY="$(openssl rand -hex 32)"
infra_started=1
"${compose[@]}" up -d --wait --wait-timeout 150 postgres valkey minio
wait_http http://127.0.0.1:9000/minio/health/ready
curl --noproxy '*' -fsS --max-time 10 -o /dev/null --request PUT \
  --aws-sigv4 'aws:amz:us-east-1:s3' --user "$LAMP_MINIO_USER:$LAMP_MINIO_PASSWORD" \
  --data-binary '' --header 'Content-Type:' \
  --header 'x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855' \
  http://127.0.0.1:9000/lamp-ci

mkdir "$work/app"
go run ./deploy/identity -out "$work/keys"
cp "$work/keys/jwks.json" "$work/app/jwks.json"
for role in runtime gateway computerd; do go build -o "$work/app/lamp-$role" "./cmd/lamp-$role"; done
python3 deploy/tests/phase3_smoke.py config >"$work/app/config.json"
chmod 755 "$work"
chmod 755 "$work/app"
chmod 644 "$work/app/config.json" "$work/app/jwks.json"
# Keep the signed object URL identical for the public test client and servers.
# Each process has its own filesystem and shares loopback with this run's MinIO.
common=(--network "container:$("${compose[@]}" ps -q minio)" --user 65534:65534 --read-only --cap-drop ALL --security-opt no-new-privileges --pids-limit 96)
fixture_mount=(--mount "type=bind,source=$root/deploy/tests/phase3_smoke.py,target=/fixture.py,readonly")
# The fixture starts a loopback HTTP listener and receives no credentials.
services+=("$run_id-fixture")
docker run -d "${common[@]}" --name "$run_id-fixture" "${fixture_mount[@]}" \
  python:3.12-alpine python -B /fixture.py fixture >/dev/null
wait_http http://127.0.0.1:18094/healthz "$run_id-fixture"

for role in runtime computerd gateway; do
  port=18091
  envargs=(--env-file "$work/keys/$role.env" --env LAMP_IDENTITY_JWKS_FILE=/app/jwks.json)
  args=(--config /app/config.json)
  if [[ "$role" == runtime ]]; then
    envargs+=(--env LAMP_POSTGRES_DSN --env LAMP_VALKEY_URL --env LAMP_MINIO_USER --env LAMP_MINIO_PASSWORD)
  elif [[ "$role" == computerd ]]; then
    port=18092
    args=(-driver mock -listen "127.0.0.1:$port" -runtime-url http://127.0.0.1:18091)
  else
    port=18090
    envargs+=(--env LAMP_SMOKE_LOGIN --env LAMP_CALL_SIGNING_KEY --env LAMP_VALKEY_URL --env LAMP_MINIO_USER --env LAMP_MINIO_PASSWORD)
  fi
  services+=("$run_id-$role")
  docker run -d "${common[@]}" --name "$run_id-$role" "${envargs[@]}" \
    --tmpfs /tmp:rw,noexec,nosuid,size=16m,uid=65534,gid=65534,mode=0700 \
    --env LAMP_AUDIT_DIR=/tmp/lamp-audit \
    --env "LAMP_LISTEN=127.0.0.1:$port" --mount "type=bind,source=$work/app,target=/app,readonly" \
    busybox:1.37 /app/lamp-"$role" "${args[@]}" >/dev/null
  probe=readyz
  if [[ "$role" == computerd ]]; then probe=healthz; fi
  wait_http "http://127.0.0.1:$port/$probe" "$run_id-fixture" "$run_id-$role"
done
docker run --rm "${common[@]}" "${fixture_mount[@]}" --env LAMP_SMOKE_LOGIN \
  python:3.12-alpine python -B /fixture.py distributed
CGO_ENABLED=1 LAMP_TEST_S3_ENDPOINT=http://127.0.0.1:9000 LAMP_TEST_S3_BUCKET=lamp-ci \
  LAMP_TEST_S3_ACCESS_KEY="$LAMP_MINIO_USER" LAMP_TEST_S3_SECRET_KEY="$LAMP_MINIO_PASSWORD" \
  go test -race -count=1 -v ./gateway -run '^TestGatewayMinIOPresignedUpload$'
# Verify persistence and cache traffic independently of the public projection.
events=$("${compose[@]}" exec -T postgres psql -X -U lamp -d lamp -Atqc 'SELECT count(*) FROM session_events')
[[ "$events" -ge 2 ]]
window=$("${compose[@]}" exec -T valkey valkey-cli --scan --pattern 'lamp:owner:{*}:window:v3:*')
[[ -n "$window" && "$window" != *$'\n'* ]]
ttl=$("${compose[@]}" exec -T valkey valkey-cli --raw TTL "$window")
[[ "$ttl" -gt 0 && "$ttl" -le 86400 ]]
