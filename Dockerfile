# syntax=docker/dockerfile:1.7

ARG GO_VERSION=1.24.13

FROM golang:${GO_VERSION}-alpine AS builder
WORKDIR /src

RUN apk add --no-cache ca-certificates git tzdata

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

# ---- Single-container All-in-One experience image (default) ----
FROM alpine:3.21 AS allinone
RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S -g 10001 lamp \
    && adduser -S -u 10001 -G lamp lamp \
    && mkdir -p /app/configs /app/migrations /app/var/media /app/var/app-views \
    && chown -R lamp:lamp /app

WORKDIR /app
COPY --from=builder /out/service /usr/local/bin/lampd
COPY deploy/configs /app/configs
COPY deploy/postgres/migrations /app/migrations

USER 10001:10001
EXPOSE 8080 8084

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=6 \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/lampd"]
CMD ["--config", "/app/configs/lamp.quickstart.yaml", "--roles=all"]

# ---- Slim split-service production image (build with --target service --build-arg SERVICE=lamp-gateway) ----
FROM alpine:3.21 AS service
ARG SERVICE=lamp-gateway
RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S -g 10001 lamp \
    && adduser -S -u 10001 -G lamp lamp \
    && mkdir -p /app/configs /app/var \
    && chown -R lamp:lamp /app

WORKDIR /app
COPY --from=builder /out/service /usr/local/bin/lamp-service
COPY deploy/configs /app/configs

USER 10001:10001
EXPOSE 8080 8081 8082 8083 8084 8093 8095

ENTRYPOINT ["/usr/local/bin/lamp-service"]
