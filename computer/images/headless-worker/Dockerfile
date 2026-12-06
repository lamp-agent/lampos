# Build from the repository root.
FROM --platform=$BUILDPLATFORM golang:1.24.13-bookworm AS guest
ARG TARGETOS
ARG TARGETARCH
ARG GOPROXY=https://proxy.golang.org,direct
WORKDIR /src
COPY go.mod go.sum ./
COPY api/ api/
COPY pkg/telemetry/ pkg/telemetry/
COPY pkg/resilience/defcon/ pkg/resilience/defcon/
COPY pkg/lifecycle/ pkg/lifecycle/
COPY pkg/admission/ pkg/admission/
COPY pkg/fault/ pkg/fault/
COPY computer/guestd/ computer/guestd/
COPY computer/snapshot/ computer/snapshot/
COPY computer/security/ computer/security/
COPY cmd/lamp-guestd/ cmd/lamp-guestd/
COPY cmd/lamp-guest-relay/ cmd/lamp-guest-relay/
RUN --mount=type=cache,id=lamp-guest-go-mod,target=/var/cache/lamp-go-mod \
    --mount=type=cache,id=lamp-guest-go-build,target=/root/.cache/go-build \
    GOMODCACHE=/var/cache/lamp-go-mod GOPROXY="file:///go/pkg/mod/cache/download,$GOPROXY" \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/lamp-guestd ./cmd/lamp-guest-relay

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends bash ca-certificates python3 python3-pip nodejs util-linux iproute2 \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd -g 1000 lamp && useradd -M -u 1000 -g lamp -d /home/lamp -s /bin/bash lamp \
 && install -d -m 0755 /home/lamp && install -d -m 0700 /home/lamp/.lamp-state /run/lamp \
 && install -d -m 0700 -o 1000 -g 1000 /home/lamp/workspace
RUN install -d -m 0755 -o 0 -g 0 /opt/lamp/skills
COPY --from=guest /out/lamp-guestd /out/lamp-guest-relay /usr/local/bin/
COPY --chmod=0755 computer/images/egress-init.sh /usr/local/sbin/lamp-egress-init
COPY --chmod=0755 computer/images/fc-init.sh /usr/local/sbin/lamp-fc-init
ENV LAMP_GUEST_WORKSPACE=/home/lamp/workspace LAMP_GUEST_STATE_DIR=/home/lamp/.lamp-state \
    LAMP_AUDIT_DIR=/home/lamp/.lamp-state/audit
WORKDIR /home/lamp/workspace
ENTRYPOINT ["/usr/local/bin/lamp-guestd"]
