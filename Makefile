SHELL := /bin/sh
BIN := $(CURDIR)/bin

# Pinned tool versions (see README, "Pinned versions").
BUF_VERSION := v1.76.0
PROTOC_GEN_GO_VERSION := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2
GRPC_GATEWAY_VERSION := v2.34.0
GOLANGCI_LINT_VERSION := v2.15.0
GOVULNCHECK_VERSION := v1.10.0
TRIVY_IMAGE := aquasec/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36

# Environment for running the binaries and the integration tests on the host
# against the emulators started by `make up`. Credentials are dummies.
DYNAMODB_PORT ?= 8700
SQS_PORT ?= 8724
PUBSUB_PORT ?= 8785
KEYCLOAK_PORT ?= 8740
OIDC_ISSUER ?= http://localhost:$(KEYCLOAK_PORT)/realms/relay
LOCAL_ENV = AWS_REGION=eu-west-1 AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local \
	AWS_ENDPOINT_URL_DYNAMODB=http://localhost:$(DYNAMODB_PORT) \
	AWS_ENDPOINT_URL_SQS=http://localhost:$(SQS_PORT) \
	PUBSUB_EMULATOR_HOST=localhost:$(PUBSUB_PORT) \
	OIDC_ISSUER=$(OIDC_ISSUER) \
	BOOTSTRAP_LOCAL=true

.DEFAULT_GOAL := help

.PHONY: help
help: ## List the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "%-18s %s\n", $$1, $$2}'

.PHONY: tools
tools: ## Install pinned build tools into ./bin
	GOBIN=$(BIN) go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	GOBIN=$(BIN) go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	GOBIN=$(BIN) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	GOBIN=$(BIN) go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@$(GRPC_GATEWAY_VERSION)
	GOBIN=$(BIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	GOBIN=$(BIN) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

$(BIN)/buf:
	$(MAKE) tools

$(BIN)/golangci-lint:
	GOBIN=$(BIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

$(BIN)/govulncheck:
	GOBIN=$(BIN) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

.PHONY: proto
proto: $(BIN)/buf ## Lint the proto files and regenerate the Go code
	cd api/proto && PATH="$(BIN):$$PATH" buf lint && PATH="$(BIN):$$PATH" buf generate

# Random local-only secrets, generated once and never committed.
.PHONY: dev-env
dev-env:
	@./scripts/dev-env.sh

.PHONY: up
up: dev-env ## Build and start the whole stack (waits until healthy)
	docker compose up -d --build --wait

.PHONY: down
down: ## Stop the stack and drop its data
	docker compose down -v --remove-orphans

.PHONY: test
test: ## Unit tests (no network, no Docker)
	go test -race -count=1 ./...

.PHONY: test-integration
test-integration: ## Integration tests against the emulators (needs `make up`)
	set -a && . ./var/keycloak.env && set +a && \
	$(LOCAL_ENV) go test -race -count=1 -tags integration ./...

.PHONY: lint
lint: lint-go vuln ## gofmt, go vet, golangci-lint and govulncheck

.PHONY: lint-go
lint-go: $(BIN)/golangci-lint
	@test -z "$$(gofmt -l cmd internal)" || { echo "gofmt needed:"; gofmt -l cmd internal; exit 1; }
	go vet -tags integration ./...
	$(BIN)/golangci-lint run --build-tags integration ./...

.PHONY: vuln
vuln: $(BIN)/govulncheck ## Known vulnerabilities reachable from the code
	$(BIN)/govulncheck ./...

.PHONY: scan-image
scan-image: ## Build the runtime image and scan it for fixable HIGH/CRITICAL vulnerabilities
	docker build -q -t relay:scan .
	docker run --rm -v /var/run/docker.sock:/var/run/docker.sock $(TRIVY_IMAGE) \
		image --quiet --exit-code 1 --severity HIGH,CRITICAL --ignore-unfixed relay:scan

.PHONY: run-api
run-api: dev-env ## Run the API on the host against the emulators
	set -a && . ./var/dev.env && set +a && \
	$(LOCAL_ENV) GRPC_ADDR=$${GRPC_ADDR:-:8792} HTTP_ADDR=$${HTTP_ADDR:-:8782} go run ./cmd/api

.PHONY: run-worker
run-worker: ## Run the worker on the host against the emulators
	$(LOCAL_ENV) WORKER_HTTP_ADDR=$${WORKER_HTTP_ADDR:-:8783} go run ./cmd/worker

.PHONY: demo
demo: up ## Start everything, send an OTP over REST and verify it
	./scripts/demo.sh

.PHONY: demo-pubsub
demo-pubsub: dev-env ## Same demo with Google Cloud Pub/Sub instead of SQS (configuration only)
	QUEUE_BACKEND=pubsub docker compose up -d --build --wait
	./scripts/demo.sh
	@echo "queue backend in use: $$(docker compose logs api --no-log-prefix | jq -Rr 'fromjson? | select(.msg == "api started") | .queue_backend' | tail -n 1)"
	docker compose up -d --wait

.PHONY: chaos
chaos: up ## Measured failure scenario: 1000 OTPs with an SMS outage in the middle
	set -a && . ./var/keycloak.env && set +a && \
	$(LOCAL_ENV) go run ./cmd/chaos

# --- Terraform (pinned, runs in a container against the local emulators) ---

infra/terraform/build/worker.zip: $(shell find cmd/lambda internal -name '*.go' -not -name '*_test.go') go.mod go.sum
	@mkdir -p infra/terraform/build
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -tags lambda.norpc -o infra/terraform/build/bootstrap ./cmd/lambda
	cd infra/terraform/build && zip -q -j -X worker.zip bootstrap

.PHONY: lambda-zip
lambda-zip: infra/terraform/build/worker.zip ## Build the Lambda deployment package

.PHONY: tf-init
tf-init: up
	./scripts/tf.sh local init -input=false

.PHONY: tf-plan
tf-plan: tf-init lambda-zip ## terraform plan against the local emulators (remote state in the S3 emulator)
	./scripts/tf.sh local plan -input=false

.PHONY: tf-apply
tf-apply: tf-init lambda-zip ## terraform apply against the local emulators
	./scripts/tf.sh local apply -input=false -auto-approve

.PHONY: tf-destroy
tf-destroy: tf-init lambda-zip ## Remove what tf-apply created in the emulators
	./scripts/tf.sh local destroy -input=false -auto-approve

.PHONY: tf-lint
tf-lint: ## terraform fmt, validate (local and aws) and tflint, all pinned
	./scripts/tf-lint.sh

.PHONY: ci-validate
ci-validate: ## Validate .gitlab-ci.yml locally (pinned gitlab-ci-local, no account)
	./scripts/gitlab-ci-validate.sh
