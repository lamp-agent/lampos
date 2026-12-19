# syntax=docker/dockerfile:1.7

ARG GO_VERSION=1.24.13

FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-bookworm AS builder
WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .

ARG SERVICE=lampd
ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/service ./cmd/${SERVICE}

FROM alpine:3.23 AS base
RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S -g 10001 lamp \
    && adduser -S -u 10001 -G lamp lamp \
    && mkdir -p /app/configs /app/migrations /app/var/media /app/var/app-views \
    && chown -R lamp:lamp /app

WORKDIR /app
COPY deploy/configs /app/configs
USER 10001:10001

# ---- Dedicated service image (set --build-arg SERVICE=lamp-scheduler) ----
FROM base AS service
COPY --from=builder /out/service /usr/local/bin/lamp-service
EXPOSE 8080 8081 8082 8084 8093 8095 9464
ENTRYPOINT ["/usr/local/bin/lamp-service"]

# ---- lampd image for combined or individual roles (default) ----
FROM base AS allinone
COPY --from=builder /out/service /usr/local/bin/lampd
COPY deploy/compose/start.sh /app/start.sh
COPY deploy/postgres/migrations /app/migrations
EXPOSE 8080 8081 8082 8084 9464

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=6 \
    CMD wget -qO- "http://127.0.0.1:${LAMP_LISTEN##*:}/readyz" >/dev/null 2>&1 || wget -qO- http://127.0.0.1:8080/readyz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/lampd"]
CMD ["--config", "/app/configs/lamp.quickstart.yaml", "--roles=all"]
