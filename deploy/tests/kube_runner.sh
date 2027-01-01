#!/usr/bin/env bash
# Bootstrap an empty Ubuntu 24.04 amd64 worker. No registry login or shared caches.
set -euo pipefail
umask 077
case "${1:-}" in
  --tools-only) ;;
  "") [[ -n ${GITHUB_STEP_SUMMARY:-} ]] || exit 2 ;;
  *) exit 2 ;;
esac
cd "$(dirname "$0")/../.."
lab=$(mktemp -d /tmp/lampos-runner.XXXXXXXX)
stage=bootstrap
exec 3>>"${GITHUB_STEP_SUMMARY:-/dev/null}"
progress() {
  stage=$1
  printf '%s\n' "$stage" | tee -a /dev/fd/3
}
cleanup() {
  local status=$?
  if ((status != 0)); then
    printf 'Failed during %s (exit %d)\n' "$stage" "$status" | tee -a /dev/fd/3
  fi
  # Go removes directory write bits when extracting dependencies. Restore
  # them only inside this run's private module cache before unlinking files.
  local modules="$lab/home/go/pkg/mod"
  if [[ -d $modules ]]; then
    find "$modules" -type d ! -perm -u+w -exec chmod u+w -- {} +
  fi
  printf '```\n' >&3
  rm -rf -- "$lab"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
printf '## LampOS cluster rehearsal\n\n```text\n' >&3
export HOME="$lab/home" PATH="$lab/go/bin:$lab/bin:/usr/bin:/bin:/usr/local/bin"
export DOCKER_HOST=unix:///var/run/docker.sock DOCKER_CONFIG="$HOME/docker" KUBECONFIG="$HOME/config"
export GOMAXPROCS=2 GOTOOLCHAIN=local GOENV=off PYTHONPATH="$lab/python" PYTHONDONTWRITEBYTECODE=1
mkdir -p "$HOME" "$DOCKER_CONFIG" "$lab/bin"
progress "Verify the Linux amd64 toolchain and Metrics Server manifest"
[[ $(uname -sm) == 'Linux x86_64' ]]
python3 -c 'import sys; assert sys.version_info[:2] == (3, 12)'

fetch() {
  local url=$1 digest=$2 target=$3
  curl -qfsSL --proto '=https' --proto-redir '=https' --retry 2 --retry-max-time 120 \
    --connect-timeout 20 --max-time 600 "$url" -o "$target"
  printf '%s  %s\n' "$digest" "$target" | sha256sum --check --status
}
fetch https://go.dev/dl/go1.24.13.linux-amd64.tar.gz \
  1fc94b57134d51669c72173ad5d49fd62afb0f1db9bf3f798fd98ee423f8d730 "$lab/go.tgz"
fetch https://get.helm.sh/helm-v3.18.6-linux-amd64.tar.gz \
  3f43c0aa57243852dd542493a0f54f1396c0bc8ec7296bbb2c01e802010819ce "$lab/helm.tgz"
fetch https://dl.k8s.io/release/v1.32.8/bin/linux/amd64/kubectl \
  0fc709a8262be523293a18965771fedfba7466eda7ab4337feaa5c028aa46b1b "$lab/bin/kubectl"
fetch https://github.com/kubernetes-sigs/kind/releases/download/v0.30.0/kind-linux-amd64 \
  517ab7fc89ddeed5fa65abf71530d90648d9638ef0c4cde22c2c11f8097b8889 "$lab/bin/kind"
fetch https://files.pythonhosted.org/packages/8b/9d/b3589d3877982d4f2329302ef98a8026e7f4443c765c46cfecc8858c6b4b/pyyaml-6.0.3-cp312-cp312-manylinux2014_x86_64.manylinux_2_17_x86_64.manylinux_2_28_x86_64.whl \
  ba1cc08a7ccde2d2ec775841541641e4548226580ab850948cbfda66a1befcdc "$lab/yaml.whl"
tar -xzf "$lab/go.tgz" -C "$lab"
tar -xzf "$lab/helm.tgz" -C "$lab/bin" --strip-components=1 linux-amd64/helm
chmod 700 "$lab/bin/"{kubectl,kind}
python3 -m zipfile -e "$lab/yaml.whl" "$lab/python"

# Import the image and manifest pins from the same code that verifies them.
(
  cd deploy/tests
  fetch https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.8.0/components.yaml \
    "$(python3 -c 'from kube_lab import MANIFEST_SHA; print(MANIFEST_SHA)')" "$lab/components.yaml"
)
[[ $(go env GOVERSION) == go1.24.13 ]]
[[ $(kind version) == "kind v0.30.0 "* ]]
[[ $(helm version --short) == v3.18.6+* ]]
[[ $(kubectl version --client -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["clientVersion"]["gitVersion"])') == v1.32.8 ]]
python3 -c 'import yaml; assert yaml.__version__ == "6.0.3"'
progress "Check rendered charts, isolation and sample reporting"
python3 deploy/tests/chart_images.py
python3 deploy/tests/kube_lab_test.py
if [[ ${1:-} == --tools-only ]]; then exit 0; fi

progress "Verify Go dependencies"
go mod download
go mod verify
git diff --exit-code --quiet -- go.mod go.sum
progress "Preload the two pinned Linux amd64 images"
[[ -S /var/run/docker.sock ]]
(
  cd deploy/tests
  docker pull --quiet --platform linux/amd64 "$(python3 -c 'from kube_lab import NODE; print(NODE)')"
  docker pull --quiet --platform linux/amd64 "$(python3 -c 'from kube_lab import METRICS; print(METRICS)')"
)
progress "Launch the private node and exercise the chart"
# Only explicit observations reach the report. Keep command errors, pod data,
# generated credentials and exception tracebacks out of Actions logs.
python3 deploy/tests/kube_delivery.py "$lab/components.yaml" --samples "$GITHUB_STEP_SUMMARY" >/dev/null 2>&1
