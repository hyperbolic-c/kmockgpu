# kmockgpu

Unified multi-vendor GPU/NPU contract simulation framework for Kubernetes testing on CPU-only nodes.

> **Status**: Architecture design (v2.1) revised after two rounds of design/source cross-review; Phase 0 contract verification and risk-reduction prototyping pending. Capabilities listed below reflect the planned target architecture and have not yet been E2E-verified in code.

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
