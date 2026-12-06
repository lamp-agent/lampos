# Managed guest images

Build the images from the repository root with Docker BuildKit. The headless image includes Python, pip, Node.js and Bash. The desktop image also provides Chromium, Openbox, Xvfb and view/control VNC endpoints. The desktop starts at 1600×900 with 24-bit color. CDP and VNC listen on the guest's loopback interface. Cluster access goes through the authenticated guest service.

```sh
docker build -f computer/images/headless-worker/Dockerfile -t lamp-guest-headless:phase10 .
docker build -f computer/images/ubuntu-desktop/Dockerfile -t lamp-guest-desktop:phase10 .
```

The desktop builder accepts `--build-arg UBUNTU_MIRROR=https://your-mirror.example/ubuntu` for sites with an Ubuntu package mirror. Packages use the distribution's signed archive metadata. Docker copies only Chromium from Microsoft's digest-pinned Playwright image for Ubuntu Noble. Configure a fixed guest image digest on each node when deploying.

Both builds reuse BuildKit caches for Go modules and compiled packages. `--build-arg GOPROXY=...` selects a module mirror. When using an approved Go builder image containing a verified `/go/pkg/mod/cache/download`, that directory is checked first. Use `--build-arg GOPROXY=off` to require a complete local module cache. These caches stay in the build environment.

On a Linux node with Docker, GNU tar and `e2fsprogs`, export a built image to a new ext4 file. Give the resulting immutable file to the Firecracker driver as its `rootfs`. Use an output directory with room for the image tar, expanded files and filesystem image during the export.

```sh
sudo sh computer/images/export-rootfs.sh lamp-guest-headless:phase10 /srv/lamp/images/worker.ext4
sudo sh computer/images/export-rootfs.sh lamp-guest-desktop:phase10 /srv/lamp/images/desktop.ext4
```

The container entrypoint is `lamp-guestd`. Firecracker boots the same binary through `/usr/local/sbin/lamp-fc-init`, which mounts the read-only instance configuration, enforces the PID cgroup and work-disk limit, and starts the guest service as PID 1. Jobs and the desktop run as UID 1000. Guestd executes the registered script from its verified SHA-256 bundle using the language interpreter in the image. Persistent files live in `/home/lamp/workspace`. The root-owned sibling directory `/home/lamp/.lamp-state` holds the guest journal. Chromium stores its browser profile inside the workspace.

Docker and Firecracker mount a dedicated 64 MiB tmpfs at `/opt/lamp/skills`. The root-owned mount permits UID 1000 to traverse and execute installed bundles. Only guestd writes there. Cold archives contain the workspace and guest receipts. After restore, the node streams each requested bundle into the new compute instance by digest.

## Network access

`egress_mode` defaults to `none`. Managed Docker, gVisor and Firecracker can enable `filtered` with an operator-owned `node.egress_origins` list of exact HTTP or HTTPS origins, for example `["https://example.com"]`. A request to an approved service can read or modify data there according to the application's credentials. Select origins whose full service surface is appropriate for the workload.

The guest has only loopback. Guestd exposes an HTTP proxy on 127.0.0.1. Firecracker assigns it an ephemeral port. Docker and gVisor relay requests through an instance-private Unix socket to the guard. Firecracker connects to its host guard over AF_VSOCK at CID 2, port 17382. The VMM exposes no network interface to the guest. The guard resolves each approved hostname, rejects private and special-use addresses, and connects to a checked numeric address. Each redirect destination must also be approved. HTTP and HTTPS use their standard ports. The guard terminates guest TLS, inspects the requested host and validates the upstream certificate with its system trust store. A guard-local key signs a non-CA leaf limited to the approved HTTPS names. Guest commands and skill scripts inherit HTTP_PROXY, HTTPS_PROXY, a localhost bypass and the combined system and proxy trust bundle. Chromium receives its public-key pin. Applications making direct TCP connections or requiring UDP, WebSockets or end-to-end TLS pinning need a different service integration.

The following opt-in tests check the Linux limits and the complete filtered request path. The filtered test sends an ordinary HTTPS GET to `example.com` and requires a 200 response.

```sh
LAMP_SECURITY_TEST_IMAGE=lamp-guest-headless:phase10 go test -race -run TestDockerKernelEnforcesLimits -v ./computer/security
LAMP_DOCKERDEV_FILTERED_TEST_IMAGE=lamp-guest-headless:phase10 go test -race -run TestDockerGuestFilteredEgress -v ./computer/drivers/dockerdev
LAMP_GVISOR_FILTERED_TEST_IMAGE=lamp-guest-headless:phase10 go test -race -run TestGVisorGuestFilteredEgress -v ./computer/drivers/dockerdev
LAMP_TEST_PACKAGE_IMAGE=lamp-guest-headless:phase10 go test -race -run TestGuestInstalledWheelSurvivesColdRestore -v ./computer/images
go test -race -run 'TestBundleCommandExecutesImmutableFileAsGuest|TestBundleTimeoutStopsChildAndRetainsReceipt' -v ./computer/guestd
LAMP_TEST_FILTERED_DESKTOP_IMAGE=lamp-guest-desktop:phase10 go test -race -run TestChromiumFilteredOrigins -v ./computer/images
```
