SHELL := /bin/bash
.DEFAULT_GOAL := help

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

GOLANGCI_VERSION := v2.16.0
GOLANGCI := bin/golangci-lint-$(GOLANGCI_VERSION)

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the binary into ./bin
	CGO_ENABLED=0 go build -trimpath -ldflags '-s -w -X main.version=$(VERSION)' -o bin/xmapi ./cmd/xmapi

.PHONY: run
run: ## Run the API with ./config.yaml
	go run ./cmd/xmapi serve

.PHONY: fmt
fmt: $(GOLANGCI) ## Format the code
	$(GOLANGCI) fmt

.PHONY: lint
lint: $(GOLANGCI) ## Run the linters
	$(GOLANGCI) run

.PHONY: test
test: ## Run the unit tests
	go test -race ./...

.PHONY: tidy
tidy: ## Tidy go.mod and go.sum
	go mod tidy

# The version is part of the file name, so changing it installs the new release.
# The install script checks the archive's SHA-256.
$(GOLANGCI):
	@mkdir -p bin/tmp
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/$(GOLANGCI_VERSION)/install.sh | sh -s -- -b bin/tmp $(GOLANGCI_VERSION)
	@mv bin/tmp/golangci-lint $@ && rmdir bin/tmp
