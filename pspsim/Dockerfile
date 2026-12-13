# syntax=docker/dockerfile:1

# Build context: the repository root, not this folder. The Go module is at
# the root. From the root:
#   docker build -f pspsim/Dockerfile -t pspsim:dev .
#
# pspsim is a test tool: two fake payment providers for demos and tests.

# The build stage runs on the machine's own architecture and cross-compiles,
# which is fast because the tool is pure Go.
FROM --platform=$BUILDPLATFORM golang:1.27.0-alpine AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
# Only what the binary is built from.
COPY go.mod go.sum ./
COPY pspsim ./pspsim
# The cache mounts keep modules and build results between builds without
# putting them into a layer. The tool needs the standard library only.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/pspsim ./pspsim/cmd/pspsim

# Nothing but the static binary and the CA certificates, for a webhook URL
# with https. No shell, no package manager.
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/pspsim /pspsim
# Any non-root id works: the tool writes no files.
USER 65532:65532
EXPOSE 8090
HEALTHCHECK --interval=10s --timeout=4s --start-period=5s --retries=3 CMD ["/pspsim", "-healthcheck"]
ENTRYPOINT ["/pspsim"]
