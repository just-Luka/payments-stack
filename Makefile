# Every tool runs through the Go toolchain at a pinned version, so nothing
# has to be installed. The first run of a tool compiles it and takes a while.
BUF           := go run github.com/bufbuild/buf/cmd/buf@v1.76.0
GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
STATICCHECK   := go run honnef.co/go/tools/cmd/staticcheck@v0.8.2
KUBECONFORM   := go run github.com/yannh/kubeconform/cmd/kubeconform@v0.8.0
# promtool comes with the Prometheus image the stack runs; the folder with
# the rules is mounted read-only.
PROMTOOL      := docker run --rm --entrypoint promtool -v "$(CURDIR)/deploy/prometheus:/etc/prometheus:ro" -w /etc/prometheus prom/prometheus:v3.17.0

# bash, for "set -o pipefail" in k8s-validate.
SHELL := /bin/bash

.PHONY: generate build test test-integration vet staticcheck lint check
.PHONY: up down demo logs images compose-validate alerts-validate k8s-validate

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

# Build the three images and start the stack; returns when every service is
# healthy. Host ports and demo values: see .env.example.
up:
	docker compose up -d --build --wait

# Stop the stack and delete its volumes.
down:
	docker compose down -v

# Needs the stack to be up. Also the end-to-end test: exits non-zero on a
# wrong result. Can be run again against the same stack.
demo:
	scripts/demo.sh

logs:
	docker compose logs -f --tail=100

# Build the three images without starting anything.
images:
	docker compose build

compose-validate:
	docker compose config -q

# Check the Prometheus configuration and the alert rules, then run the tests
# of the rules. Needs Docker.
alerts-validate:
	$(PROMTOOL) check config prometheus.yml
	$(PROMTOOL) test rules alerts_test.yml

# Render the Kubernetes manifests and check them, and the Secret template,
# against the API schemas. Needs kubectl for the rendering; no cluster is
# contacted. With pipefail a failed rendering fails the target; without it
# the checker would be handed nothing and pass.
k8s-validate:
	set -o pipefail; kubectl kustomize deploy/k8s | $(KUBECONFORM) -strict -summary -kubernetes-version 1.32.0
	$(KUBECONFORM) -strict -summary -kubernetes-version 1.32.0 deploy/k8s/secrets.example.yaml
