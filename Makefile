# Every tool runs through the Go toolchain at a pinned version, so nothing
# has to be installed. The first run of a tool compiles it and takes a while.
BUF           := go run github.com/bufbuild/buf/cmd/buf@v1.76.0
GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
STATICCHECK   := go run honnef.co/go/tools/cmd/staticcheck@v0.8.2

.PHONY: generate build test test-integration vet staticcheck lint check

# Regenerate gen/ from api/proto.
generate:
	$(BUF) generate

build:
	go build ./...

# Unit and property tests. No Docker needed.
test:
	go test ./... -race -count=1

# Tests against real services in containers. Needs Docker. Packages run one
# after the other (-p 1), so only one set of containers is up at a time.
test-integration:
	go test -tags=integration ./... -race -count=1 -p 1

vet:
	go vet ./...
	go vet -tags=integration ./...

staticcheck:
	$(STATICCHECK) ./...
	$(STATICCHECK) -tags=integration ./...

lint:
	$(GOLANGCI_LINT) run ./...

check: build vet staticcheck lint test
