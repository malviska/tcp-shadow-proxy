BINARY  := shadowproxy
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: build test cover bench lint run demo docker clean

build: ## Build bin/shadowproxy
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/shadowproxy

test: ## Run all tests with the race detector
	go test -race -count=1 ./...

cover: ## Show test coverage per function
	go test -count=1 -coverprofile=coverage.out ./internal/...
	go tool cover -func=coverage.out | tail -1

bench: ## Run the latency and throughput benchmarks
	go test -run '^$$' -bench . -benchtime 2s ./internal/proxy

lint: ## gofmt and go vet
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	go vet ./...

demo: ## Start the toy primary (:9001) and shadow (:9002)
	go run ./examples/demo

run: ## Run the proxy with the example config
	go run ./cmd/shadowproxy -config examples/config.json -log-level debug

docker: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t $(BINARY):$(VERSION) .

clean:
	rm -rf bin coverage.out
