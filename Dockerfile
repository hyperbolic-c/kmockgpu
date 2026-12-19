# syntax=docker/dockerfile:1
FROM golang:1.27-bookworm AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY api ./api
COPY cmd ./cmd
COPY pkg ./pkg
COPY profiles ./profiles

RUN CGO_ENABLED=0 go build -trimpath -o /out/kmockgpu-agent ./cmd/kmockgpu-agent && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmockgpu-nri ./cmd/kmockgpu-nri && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmockctl ./cmd/kmockctl && \
    CGO_ENABLED=0 go build -trimpath -o /out/kmock-smi ./cmd/kmock-smi

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/kmockgpu-agent /usr/local/bin/kmockgpu-agent
COPY --from=builder /out/kmockgpu-nri /usr/local/bin/kmockgpu-nri
COPY --from=builder /out/kmockctl /usr/local/bin/kmockctl
COPY --from=builder /out/kmock-smi /usr/local/bin/kmock-smi
COPY --from=builder /src/profiles /etc/kmockgpu/profiles

ENTRYPOINT ["/usr/local/bin/kmockgpu-agent"]
