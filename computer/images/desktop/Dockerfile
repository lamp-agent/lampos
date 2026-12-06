FROM --platform=$BUILDPLATFORM golang:1.24.13-bookworm AS snapshot
ARG TARGETOS TARGETARCH
ARG GOPROXY=https://proxy.golang.org,direct
WORKDIR /src
COPY go.mod go.sum ./
COPY api/ api/
COPY pkg/telemetry/ pkg/telemetry/
COPY pkg/resilience/defcon/ pkg/resilience/defcon/
COPY pkg/fault/ pkg/fault/
COPY pkg/lifecycle/ pkg/lifecycle/
COPY pkg/admission/ pkg/admission/
COPY computer/guestd/ computer/guestd/
COPY computer/security/ computer/security/
COPY computer/snapshot/ computer/snapshot/
COPY cmd/lamp-guestd/ cmd/lamp-guestd/
RUN --mount=type=cache,id=lamp-guest-go-mod,target=/var/cache/lamp-go-mod \
    --mount=type=cache,id=lamp-guest-go-build,target=/root/.cache/go-build \
    GOMODCACHE=/var/cache/lamp-go-mod GOPROXY="file:///go/pkg/mod/cache/download,$GOPROXY" \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /out/lamp-guestd ./cmd/lamp-guestd

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates bash python3 python3-pip python3-websocket python3-pil python3-pyatspi \
      dbus-daemon nodejs chromium xvfb openbox x11vnc xdotool socat fonts-liberation thunar mousepad \
 && rm -rf /var/lib/apt/lists/* \
 && useradd -m -u 1000 -s /bin/bash lamp && install -d -o lamp -g lamp /home/lamp/workspace \
 && install -o lamp -g lamp -m 0644 /dev/null /home/lamp/workspace/.lamp-workspace
COPY --from=snapshot /out/lamp-guestd /usr/local/bin/lamp-guestd
COPY computer/images/session.py computer/images/desktop/browser.py computer/images/desktop/desktop.py computer/images/desktop/start.sh /opt/lamp/
USER 1000:1000
WORKDIR /home/lamp/workspace
ENV DISPLAY=:1 HOME=/home/lamp
CMD ["/bin/sh", "/opt/lamp/start.sh"]
