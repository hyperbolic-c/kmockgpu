GO ?= go
TEST_FLAGS ?= -race -count=1

.PHONY: all build build-ui build-console-ui dev-ui-mock preview-ui-mock test test-ui test-phase0 test-phase1a test-phase1b test-phase1c test-phase2 test-phase3 test-phase4 vet fmt clean

all: vet build test

build:
	mkdir -p bin
	$(GO) build -o bin/kmockgpu-agent ./cmd/kmockgpu-agent
	$(GO) build -o bin/kmockgpu-controller ./cmd/kmockgpu-controller
	$(GO) build -o bin/kmockgpu-console ./cmd/kmockgpu-console
	$(GO) build -o bin/kmockgpu-nri ./cmd/kmockgpu-nri
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/kmockgpu-procfs-hook ./cmd/kmockgpu-procfs-hook
	$(GO) build -o bin/kmockctl ./cmd/kmockctl
	$(GO) build -o bin/kmock-smi ./cmd/kmock-smi
	$(GO) build -o bin/kmock-capture ./cmd/kmock-capture

build-ui:
	npm --prefix web run build
	rm -rf pkg/console/ui/dist
	cp -R web/dist pkg/console/ui/dist

build-console-ui: build-ui
	mkdir -p bin
	$(GO) build -tags embed_ui -o bin/kmockgpu-console ./cmd/kmockgpu-console

dev-ui-mock:
	npm --prefix web run dev:mock

preview-ui-mock:
	npm --prefix web run preview:mock

test-ui:
	npm --prefix web run typecheck
	npm --prefix web run test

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

test-phase2:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase2/...

test-phase3:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase3/...

test-phase4:
	$(GO) test $(TEST_FLAGS) -v ./tests/phase4/...

fmt:
	gofmt -w ./api ./cmd ./pkg ./tests

clean:
	rm -rf bin dist coverage.txt web/dist web/dist-mock pkg/console/ui/dist
