SHELL := /bin/bash
.DEFAULT_GOAL := help

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

GOLANGCI_VERSION := v2.16.0
GOLANGCI := bin/golangci-lint-$(GOLANGCI_VERSION)

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the binary into ./bin
	CGO_ENABLED=0 go build -trimpath -ldflags '-s -w -X main.version=$(VERSION)' -o bin/xmapi ./cmd/xmapi

# Not a secret: it only opens the database of docker-compose.yml.
run migrate: export XMAPI_DATABASE__PASSWORD ?= xmapi

.PHONY: db
db: ## Start a local PostgreSQL in Docker
	docker compose up -d --wait postgres

.PHONY: kafka
kafka: ## Start a local Kafka in Docker and create the topic
	docker compose run --rm kafka-init

.PHONY: events
events: ## Print the events in the local Kafka, until Ctrl-C
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic xm.companies.v1 --from-beginning \
		--formatter-property print.headers=true --formatter-property print.key=true

.PHONY: migrate
migrate: ## Create or update the tables of the local database
	go run ./cmd/xmapi migrate up

.PHONY: keys
keys: ## Create the keys for development in ./dev if they are missing
	@go run ./cmd/xmapi token keys

.PHONY: token
token: keys ## Print a token for development, ARGS='--sub me --ttl 5m'
	@go run ./cmd/xmapi token mint $(ARGS)

.PHONY: run
run: keys ## Run the API and the relay with ./config.yaml
	go run ./cmd/xmapi serve --with-relay

.PHONY: fmt
fmt: $(GOLANGCI) ## Format the code
	$(GOLANGCI) fmt

.PHONY: lint
lint: $(GOLANGCI) ## Run the linters
	$(GOLANGCI) run

.PHONY: test
test: ## Run the unit tests
	go test -race ./...

.PHONY: test-integration
test-integration: ## Run all tests, also those that need Docker
	go test -race -tags integration ./...

FUZZTIME ?= 20s
FUZZ_TARGETS := FuzzNewName FuzzNewDescription FuzzDecodeFields FuzzHandlers

.PHONY: fuzz $(FUZZ_TARGETS)
fuzz: ## Fuzz the validation and the decoding, FUZZTIME=20s
	@$(MAKE) --no-print-directory -j$(words $(FUZZ_TARGETS)) $(FUZZ_TARGETS)

$(FUZZ_TARGETS):
	go test -run '^$$' -fuzz '^$@$$' -fuzztime $(FUZZTIME) -parallel 2 ./$$(dirname $$(grep -rlw 'func $@' internal))

.PHONY: bench
bench: ## Run the benchmarks
	go test -run '^$$' -bench . ./internal/company ./internal/httpapi

.PHONY: escape
escape: ## Show what the validation and decoding code allocate on the heap
	@go build -gcflags=-m=1 ./internal/company ./internal/httpapi 2>&1 | \
		grep -E '(company/.*|httpapi/body.go).*(escapes to heap|moved to heap)' | sort -u

.PHONY: tidy
tidy: ## Tidy go.mod and go.sum
	go mod tidy

# The version is part of the file name, so changing it installs the new release.
# The install script checks the archive's SHA-256.
$(GOLANGCI):
	@mkdir -p bin/tmp
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/$(GOLANGCI_VERSION)/install.sh | sh -s -- -b bin/tmp $(GOLANGCI_VERSION)
	@mv bin/tmp/golangci-lint $@ && rmdir bin/tmp
