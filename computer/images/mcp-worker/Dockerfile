# Build from the repository root. This image runs a single owner's fixed command.
FROM --platform=$BUILDPLATFORM golang:1.24.13-bookworm AS build
ARG TARGETOS TARGETARCH
ARG GOPROXY=https://proxy.golang.org,direct
WORKDIR /src
COPY go.mod go.sum ./
COPY api/ api/
COPY pkg/telemetry/ pkg/telemetry/
COPY pkg/resilience/defcon/ pkg/resilience/defcon/
COPY pkg/lifecycle/ pkg/lifecycle/
COPY pkg/fault/ pkg/fault/
COPY cmd/lamp-mcp-worker/ cmd/lamp-mcp-worker/
RUN --mount=type=cache,id=lamp-guest-go-mod,target=/var/cache/lamp-go-mod \
    --mount=type=cache,id=lamp-guest-go-build,target=/root/.cache/go-build \
    GOMODCACHE=/var/cache/lamp-go-mod GOPROXY="file:///go/pkg/mod/cache/download,$GOPROXY" \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -mod=readonly -o /worker ./cmd/lamp-mcp-worker

RUN install -d -m 0700 /audit-volume/segments

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /worker /worker
COPY --from=build --chown=65532:65532 /audit-volume/ /var/lib/lamp/audit/
USER nonroot:nonroot
ENV LAMP_MCP_WORKER_LISTEN=0.0.0.0:9071
ENV LAMP_AUDIT_DIR=/var/lib/lamp/audit/segments
EXPOSE 9071
ENTRYPOINT ["/worker"]
CMD ["/worker","--clock-stdio"]
