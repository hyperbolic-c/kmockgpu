# syntax=docker/dockerfile:1
FROM golang:1.27-bookworm AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY api ./api
COPY cmd ./cmd
COPY pkg ./pkg
COPY profiles ./profiles
COPY shims ./shims

# Build Go binaries AND production C shims (P0-02: env-locked production libdcmi.so + libmockfs.so).
RUN CGO_ENABLED=0 go build -trimpath -o /out/kmockgpu-agent ./cmd/kmockgpu-agent && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmockgpu-controller ./cmd/kmockgpu-controller && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmockgpu-nri ./cmd/kmockgpu-nri && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmockgpu-procfs-hook ./cmd/kmockgpu-procfs-hook && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmockctl ./cmd/kmockctl && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmock-smi ./cmd/kmock-smi && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmock-capture ./cmd/kmock-capture && \
    make -C shims prod && \
    mkdir -p /out/shims/ascend /out/shims/libmockfs && \
    cp shims/build/libdcmi.so /out/shims/ascend/libdcmi.so && \
    cp shims/build/libmockfs.so /out/shims/libmockfs/libmockfs.so

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/kmockgpu-agent /usr/local/bin/kmockgpu-agent
COPY --from=builder /out/kmockgpu-controller /usr/local/bin/kmockgpu-controller
COPY --from=builder /out/kmockgpu-nri /usr/local/bin/kmockgpu-nri
COPY --from=builder /out/kmockgpu-procfs-hook /usr/local/bin/kmockgpu-procfs-hook
COPY --from=builder /out/kmockctl /usr/local/bin/kmockctl
COPY --from=builder /out/kmock-smi /usr/local/bin/kmock-smi
COPY --from=builder /out/kmock-capture /usr/local/bin/kmock-capture
COPY --from=builder /out/shims /opt/kmockgpu/shims
COPY --from=builder /src/profiles /etc/kmockgpu/profiles

ENTRYPOINT ["/usr/local/bin/kmockgpu-agent"]
