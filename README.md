# kmockgpu

Unified multi-vendor GPU/NPU contract simulation framework for Kubernetes testing on CPU-only nodes.

> **Status**: Active Phase 1 remediation in progress following Codex Phase 1 review. Core models, WAL Ledger, Device Plugin gRPC, K8s adapter, HAMi v2.11.1 codecs, UDS isolation, and Mokka/NRI integration are being hardened (`UNIT_PASS` / `INTEGRATION_PASS`); live Kind/K3s cluster `E2E_PASS` remains pending until cluster regression completes. Target versions locked: Kubernetes `v1.38.0`, containerd `v2.4.3`, HAMi `v2.11.1`, NVIDIA Mokka `12eb12e`.

## Scope and limitations

- Simulates accelerator software contracts for Kubernetes scheduling, observability, and fault-remediation testing. Compute execution, data movement, and real device performance benchmarking are outside the project scope.
- Native vendor component compatibility is qualified per vendor, component version, container runtime configuration, and validated capability level.

## Planned Target Accelerators

- **NVIDIA GPU** (L1 scheduling/slicing + L2 via pinned NVIDIA Mokka integration with enforced view/write isolation)
- **Huawei Ascend NPU** (L1 scheduling/HAMi vNPU + L2 Thin C `libdcmi.so` shim, gated by SDK evidence)
- **MetaX GPU** (L1 whole-card & sGPU + L2 Thin C `libmxsml.so` shim, gated by SDK evidence)
- **KunlunXin XPU** (L1 whole-card & vXPU + L2 Thin C `libxpuml.so` shim, gated by SDK evidence)

## Target Test Scenarios

- Kubernetes scheduling & slicing (Device Plugin, HAMi/vGPU, Volcano, and planned DRA support)
- Observability & topology discovery (Unified L1 Exporter, and version-qualified native exporters in L2)
- Fault injection & remediation chain verification (versioned fault engine, simulated kernel logs by default)
- Built-in multi-vendor `kmock-smi` CLI and version-qualified native vendor tooling

## Documentation

- [Architecture Design & Vendor Contract Matrix (v2.1)](docs/architecture.md)
- [Phase 0 Exit Gate Verification Report](docs/phase0-report.md)
- [Phase 1 Completion & Acceptance Report (1A + 1B + 1C)](docs/phase1-report.md)
- [Locked Target Version & License Matrix](docs/vendors/version-matrix.yaml)
- [Vendor Contract Evidence Index](docs/vendors/evidence-index.yaml)
- [Domestic Accelerator SDK Acquisition Checklist](docs/vendors/acquisition-checklist.md)
