#!/usr/bin/env bash
# Run from the repository root in the SDK job. A checkout must include the
# pinned release tags. Keep old source out of the candidate's Go module.
set -euo pipefail

previous=v1.10.0
pin="$(PYTHONPATH=sdk python3 -B -c 'import sys, test_compatibility as c; print(c.BASELINES[sys.argv[1]])' "$previous")"
ref="$(git --no-replace-objects rev-parse --verify "refs/tags/$previous^{commit}")"
if [[ "$pin" != "$ref" || ! "$pin" =~ ^[a-f0-9]{40}$ ]]; then
  echo "Expected the pinned $previous release commit from sdk/test_compatibility.py" >&2
  exit 1
fi

tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT
mkdir "$tmp/source"
git --no-replace-objects archive "$pin" | tar -xf - -C "$tmp/source"
(
  cd "$tmp/source"
  go build -mod=readonly -trimpath -buildvcs=false -o "$tmp/previous" ./cmd/lampd
)
go build -mod=readonly -trimpath -buildvcs=false -o "$tmp/candidate" ./cmd/lampd
python3 -B deploy/tests/application_rollout.py \
  --previous "$tmp/previous" --previous-sha256 "$(sha256sum "$tmp/previous" | cut -d' ' -f1)" \
  --candidate "$tmp/candidate" --candidate-sha256 "$(sha256sum "$tmp/candidate" | cut -d' ' -f1)"
