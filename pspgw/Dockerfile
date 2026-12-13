# syntax=docker/dockerfile:1

# Build context: the repository root, not this folder. The Go module and
# the generated gRPC code are at the root. From the root:
#   docker build -f pspgw/Dockerfile -t pspgw:dev .

# The build stage runs on the machine's own architecture and cross-compiles,
# which is fast because the service is pure Go.
FROM --platform=$BUILDPLATFORM golang:1.27.0-alpine AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
# Only what the binary is built from. The other services are not copied,
# so a change in them does not rebuild this image.
COPY go.mod go.sum ./
COPY gen ./gen
COPY pspgw ./pspgw
# The cache mounts keep modules and build results between builds without
# putting them into a layer. Only modules that the binary needs are fetched.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/pspgw ./pspgw/cmd/pspgw

# Nothing but the static binary and the CA certificates, which a call to a
# provider over https needs. No shell, no package manager.
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/pspgw /pspgw
# Any non-root id works: the service writes no files.
USER 65532:65532
EXPOSE 8081 50051
# Liveness only: the binary asks itself for /healthz. Whether Kafka answers
# is /readyz, and no reason to restart this container.
HEALTHCHECK --interval=10s --timeout=4s --start-period=5s --retries=3 CMD ["/pspgw", "-healthcheck"]
ENTRYPOINT ["/pspgw"]
