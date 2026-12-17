BINARY_NAME := pulse
CMD_PATH := ./cmd/agent
BUILD_DIR := ./bin

.PHONY: all build build-linux run test test-race bench vet lint fmt tidy clean infra-up infra-down promtool-test

all: fmt vet test build

build:
	go build -o $(BUILD_DIR)/$(BINARY_NAME) $(CMD_PATH)

build-linux:
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o $(BUILD_DIR)/$(BINARY_NAME)-linux-amd64 $(CMD_PATH)

run:
	go run $(CMD_PATH)

test:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

bench:
	go test -run='^$$' -bench . -benchmem ./internal/collector ./internal/sender ./internal/spool

vet:
	go vet ./...

lint:
	golangci-lint run ./...

fmt:
	gofmt -s -w .

tidy:
	go mod tidy

clean:
	rm -rf $(BUILD_DIR) coverage.out *.prof

infra-up:
	docker compose --env-file .env -f deploy/compose.yaml up -d

infra-down:
	docker compose -f deploy/compose.yaml down

promtool-test:
	docker run --rm --entrypoint promtool -v "$(CURDIR)/deploy/prometheus:/etc/prometheus:ro" prom/prometheus:v3.2.1 check config /etc/prometheus/prometheus.yml
	docker run --rm --entrypoint promtool -v "$(CURDIR)/deploy/prometheus:/etc/prometheus:ro" prom/prometheus:v3.2.1 test rules /etc/prometheus/alerts_test.yml
