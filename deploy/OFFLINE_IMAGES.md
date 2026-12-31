# Install LampOS from offline images

Starting with v1.5.0, each [GitHub Release](https://github.com/lamp-agent/lampos/releases)
provides five public OCI archives. Each contains the Linux amd64 and arm64
images under one index. You can download them without signing in to GHCR.

| Archive | Services |
| --- | --- |
| `lampos.oci.tar` | Gateway, Runtime, Realtime and the combined daemon |
| `lampos-app.oci.tar` | App |
| `lampos-evolved.oci.tar` | Evolved |
| `lampos-scheduler.oci.tar` | Scheduler |
| `lampos-web.oci.tar` | Web |

## Download and verify

Run these Bash commands in an empty directory with curl, GNU sha256sum,
jq and [ORAS](https://oras.land/docs/installation/) 1.5.0 available.
Use the release version without its leading `v`.

```bash
set -euo pipefail
version=1.5.0
base="https://github.com/lamp-agent/lampos/releases/download/v$version"
images=(lampos lampos-app lampos-evolved lampos-scheduler lampos-web)
files=(release.json "lampos-$version.tgz")
for image in "${images[@]}"; do
  files+=("$image.oci.tar")
done
for file in SHA256SUMS.txt "${files[@]}"; do
  curl -fL "$base/$file" -o "$file"
done
```

Copy the downloads to the destination. Keep `version`, `images` and `files`
set as above in the destination shell. Run the checks there before importing.
The SHA-256 entry in `SHA256SUMS.txt` covers the whole tar file and matches
`image_archives[image].sha256` in `release.json`. The digest in
`images[image]` identifies the multi-platform index inside that archive.

```bash
set -euo pipefail
for file in "${files[@]}"; do
  awk -v file="$file" '$2 == file {print; count++} END {exit count != 1}' SHA256SUMS.txt |
    sha256sum --check --strict
done
test "$(jq -er .version release.json)" = "$version"
for image in "${images[@]}"; do
  expected=$(jq -er --arg image "$image" '.images[$image]' release.json)
  test "$(oras resolve --oci-layout "./$image.oci.tar:$version")" = "$expected"
done
```

If you downloaded every release asset, `sha256sum --check --strict SHA256SUMS.txt`
also checks the platform binaries and the demo.

## Mirror all platforms to a cluster registry

Use an authenticated, writable namespace with immutable version tags.
Change the example registry to your own. [ORAS copy](https://oras.land/docs/commands/oras_cp/)
transfers all manifests in the index, including build attestations.
Stop if any destination digest changes.

```bash
registry=registry.example.org/platform
for image in "${images[@]}"; do
  target="$registry/$image:$version"
  oras cp --from-oci-layout "./$image.oci.tar:$version" "$target"
  expected=$(jq -er --arg image "$image" '.images[$image]' release.json)
  test "$(oras resolve "$target")" = "$expected"
done
jq --arg registry "$registry" \
  '{global: {imageRegistry: $registry, imageDigests: .images}}' release.json > mirror-images.json
helm template lamp "lampos-$version.tgz" -f mirror-images.json
```

Pass `-f mirror-images.json` alongside your deployment values. Configure pull
Secrets for the destination registry as needed. The [Kubernetes guide](helm/lampos/README.md)
covers configuration, database migrations and shared infrastructure. The
archives contain the LampOS services. Provision databases, model endpoints
and other external dependencies separately.

## Load a single platform into Docker or Podman

Use [Skopeo](https://github.com/containers/skopeo/blob/main/docs/skopeo-copy.1.md)
to select one platform and create a local Docker archive. Choose `amd64` or
`arm64` for the target Linux machine. Run this with a fresh output filename.

```bash
arch=amd64
image=lampos
skopeo --override-os linux --override-arch "$arch" copy \
  "oci-archive:./$image.oci.tar:$version" \
  "docker-archive:./$image-$arch.docker.tar:localhost/$image:$version"
```

Load the result with either `docker image load -i "./$image-$arch.docker.tar"`
or `podman load -i "./$image-$arch.docker.tar"`. For the combined daemon, run
`docker run --rm --pull=never "localhost/lampos:$version" --version` or the
equivalent Podman command. This conversion selects a single image. Keep the
original OCI archives for multi-platform deployments and digest pinning.

## Resume an interrupted release

The [release workflow](../.github/workflows/release.yml) keeps the exact
Buildx archives for seven days. Each archive is bound to one commit, image
name and version. A manual workflow dispatch checks the build locally.
Only a version tag push can stage images or publish a release.

If staging reports a missing registry blob, the uploader tries the same
archive again after 5 seconds and then 15 seconds. It checks every remote
index before issuing the five receipts. Staging creates no registry tags.
The publisher verifies those receipts against the original archives and
checks the complete GitHub release before promoting any fixed image tags.

Use **Re-run failed jobs** within the retention period to reuse the build.
If an archive, commit or existing fixed tag differs, inspect the mismatch
before continuing. A new build can have different provenance and bytes even
when the source is unchanged. Never replace an existing release with it.
