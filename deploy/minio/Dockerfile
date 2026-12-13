# syntax=docker/dockerfile:1.7
FROM golang:1.24.13-bookworm AS build
WORKDIR /src
# Final upstream community release, RELEASE.2025-10-15T17-29-55Z.
ADD --checksum=sha256:45521908307306e925c98d629e1c17d78c8b72b6ee242b1bfb1409f7d8ee5841 https://codeload.github.com/minio/minio/tar.gz/9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a /tmp/minio.tar.gz
RUN tar -xzf /tmp/minio.tar.gz --strip-components=1 && rm /tmp/minio.tar.gz
ARG GOPROXY=https://proxy.golang.org,direct
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -mod=readonly -tags kqueue -trimpath -ldflags="-s -w \
    -X github.com/minio/minio/cmd.Version=2025-10-15T17:29:55Z \
    -X github.com/minio/minio/cmd.CopyrightYear=2025 \
    -X github.com/minio/minio/cmd.ReleaseTag=RELEASE.2025-10-15T17-29-55Z \
    -X github.com/minio/minio/cmd.ShortCommitID=9e49d5e7a648 \
    -X github.com/minio/minio/cmd.CommitID=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a" -o /bin/minio .

FROM alpine:3.23
COPY --from=build /src/LICENSE /usr/share/licenses/minio/LICENSE
COPY --from=build /bin/minio /usr/local/bin/minio
ENTRYPOINT ["minio"]
