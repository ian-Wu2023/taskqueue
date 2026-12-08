SHELL := /bin/bash
.DEFAULT_GOAL := help

MODULE      := $(shell go list -m)
BIN_DIR     := bin
GO_FILES    := $(shell find . -name '*.go' -not -path './vendor/*')
REDIS_ADDR  ?= localhost:6379
COMPOSE     := docker compose
COVER_FILE  := coverage.out

export REDIS_ADDR

##@ General
.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "Usage: make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Local environment
.PHONY: up up-tools down clean-data logs redis-cli
up: ## Start Redis and wait until healthy
	$(COMPOSE) up -d --wait redis

up-tools: ## Start Redis plus RedisInsight UI (http://localhost:5540)
	$(COMPOSE) --profile tools up -d --wait

down: ## Stop containers (keeps data volume)
	$(COMPOSE) --profile tools down

clean-data: ## Stop containers AND delete the Redis volume
	$(COMPOSE) --profile tools down -v

logs: ## Tail Redis logs
	$(COMPOSE) logs -f redis

redis-cli: ## Open redis-cli inside the container
	$(COMPOSE) exec redis redis-cli

##@ Full stack (Docker)
.PHONY: stack stack-down demo-docker
stack: ## Build and start Redis + API + 2 workers (http://localhost:8080)
	$(COMPOSE) up -d --build --wait

stack-down: ## Stop the full stack (keeps data volume)
	$(COMPOSE) --profile demo --profile tools down

demo-docker: ## Run the 10k-job benchmark inside Docker
	$(COMPOSE) run --rm demo

##@ Development
.PHONY: fmt vet lint tidy
fmt: ## Format code (gofmt + goimports via golangci-lint)
	golangci-lint fmt

vet: ## Run go vet
	go vet ./...

lint: ## Run golangci-lint
	golangci-lint run ./...

tidy: ## Tidy and verify go.mod
	go mod tidy
	go mod verify

##@ Testing
.PHONY: test test-race test-integration cover
test: ## Run unit tests
	go test -count=1 ./...

test-race: ## Run unit tests with the race detector
	go test -race -count=1 ./...

test-integration: up ## Run integration tests against Docker Redis
	go test -race -count=1 -tags=integration ./...

cover: ## Unit + integration tests with HTML coverage report
	go test -race -count=1 -tags=integration -coverprofile=$(COVER_FILE) -covermode=atomic ./...
	go tool cover -html=$(COVER_FILE) -o coverage.html
	@go tool cover -func=$(COVER_FILE) | tail -1

##@ Benchmark
.PHONY: demo bench
demo: up ## Run the 10k-job end-to-end demo against local Redis
	go run ./cmd/demo

bench: up ## Print burst + steady-load benchmark rows as Markdown (for the README)
	@go run ./cmd/demo -format markdown
	@echo
	@go run ./cmd/demo -rate 2000 -format markdown

##@ Build & run
.PHONY: build run-server run-worker clean
build: ## Build all binaries into ./bin
	@mkdir -p $(BIN_DIR)
	go build -trimpath -o $(BIN_DIR)/ ./cmd/...

run-server: up ## Run the HTTP API server
	go run ./cmd/server

run-worker: up ## Run a worker process
	go run ./cmd/worker

clean: ## Remove build and coverage artefacts
	rm -rf $(BIN_DIR) $(COVER_FILE) coverage.html

##@ CI
.PHONY: ci
ci: tidy vet lint test-race ## Everything CI runs (no Docker needed)
