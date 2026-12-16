BINARY_NAME := pulse
CMD_PATH := ./cmd/agent
BUILD_DIR := ./bin

.PHONY: all build build-linux run test test-race vet lint fmt tidy clean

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
