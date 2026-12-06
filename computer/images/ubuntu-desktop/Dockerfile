# Build from the repository root. The pinned official Noble browser image
# publishes architecture-specific Chromium binaries for amd64 and arm64.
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

FROM mcr.microsoft.com/playwright:v1.65.1-noble@sha256:1507cbfc550a63a6b7396791ca4f00df17beb56342d2447b3f106c306f525579 AS browser

FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
ARG UBUNTU_MIRROR
COPY --from=guest /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN sed -i 's|http://|https://|g' /etc/apt/sources.list.d/ubuntu.sources \
 && if [ -n "$UBUNTU_MIRROR" ]; then sed -i -e "s|https://archive.ubuntu.com/ubuntu|$UBUNTU_MIRROR|g" -e "s|https://security.ubuntu.com/ubuntu|$UBUNTU_MIRROR|g" /etc/apt/sources.list.d/ubuntu.sources; fi \
 && printf 'Acquire::Retries "4";\n' > /etc/apt/apt.conf.d/80lamp-retries
RUN apt-get update && apt-get install -y --no-install-recommends \
      bash ca-certificates python3 python3-pip python3-pil python3-pyatspi dbus-daemon nodejs util-linux iproute2 \
      xvfb openbox x11vnc xdotool thunar mousepad fonts-liberation libasound2t64 libatk-bridge2.0-0t64 \
      libcups2t64 libgbm1 libgtk-3-0t64 libnspr4 libnss3 libxkbcommon0 fonts-noto-color-emoji \
 && rm -rf /var/lib/apt/lists/* \
 && usermod -l lamp -d /home/lamp -s /bin/bash ubuntu && groupmod -n lamp ubuntu \
 && install -d -m 0755 /home/lamp && install -d -m 0700 /home/lamp/.lamp-state /run/lamp \
 && install -d -m 0700 -o 1000 -g 1000 /home/lamp/workspace
COPY --from=browser /ms-playwright/chromium-1255/ /opt/lamp/chromium/
RUN chrome="$(find /opt/lamp/chromium -type f \( -name chrome -o -name chromium \) -print -quit)" \
 && test -x "$chrome" && ln -s "$chrome" /usr/local/bin/chromium && /usr/local/bin/chromium --version
RUN install -d -m 0755 -o 0 -g 0 /opt/lamp/skills
COPY --from=guest /out/lamp-guestd /out/lamp-guest-relay /usr/local/bin/
COPY --chmod=0755 computer/images/egress-init.sh /usr/local/sbin/lamp-egress-init
COPY --chmod=0755 computer/images/fc-init.sh /usr/local/sbin/lamp-fc-init
COPY --chmod=0755 computer/images/ubuntu-desktop/start.sh /usr/local/bin/lamp-desktop-start
COPY computer/images/desktop/desktop.py /opt/lamp/desktop.py
ENV LAMP_GUEST_WORKSPACE=/home/lamp/workspace LAMP_GUEST_STATE_DIR=/home/lamp/.lamp-state \
    LAMP_AUDIT_DIR=/home/lamp/.lamp-state/audit \
    LAMP_GUEST_DESKTOP_START=/usr/local/bin/lamp-desktop-start LAMP_GUEST_BROWSER_URL=http://127.0.0.1:9222
WORKDIR /home/lamp/workspace
ENTRYPOINT ["/usr/local/bin/lamp-guestd"]
