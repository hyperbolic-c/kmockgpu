GO ?= go
TEST_FLAGS ?= -race -count=1

.PHONY: all build test test-phase0 test-phase1a test-phase1b test-phase1c vet fmt clean

all: vet build test

build:
	mkdir -p bin
	$(GO) build -o bin/kmockgpu-agent ./cmd/kmockgpu-agent
	$(GO) build -o bin/kmockgpu-nri ./cmd/kmockgpu-nri
	$(GO) build -o bin/kmockctl ./cmd/kmockctl
	$(GO) build -o bin/kmock-smi ./cmd/kmock-smi

vet:
	$(GO) vet ./...

test:
	$(GO) test $(TEST_FLAGS) ./...

test-phase0:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase0/...

test-phase1a:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase1a/...

test-phase1b:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase1b/...

test-phase1c:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase1c/...

fmt:
	gofmt -w ./api ./cmd ./pkg ./tests

clean:
	rm -rf bin dist coverage.txt
