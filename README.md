# kmockgpu

Unified multi-vendor GPU/NPU contract simulation framework for Kubernetes testing on CPU-only nodes.

> **Status**: **Phase 0, Phase 1 (1A/1B/1C), and Phase 2** implemented, Codex-reviewed, remediated, and passing all **5/5 GitHub Actions CI jobs** ([latest CI](https://github.com/hyperbolic-c/kmockgpu/actions)).
> - **Live Kind `E2E_PASS`**: 4-vendor L1-A kubelet Device Plugin gRPC registration, real Pod scheduling & `Allocate` RPC, CEL `ValidatingAdmissionPolicy`, Unified L1 Exporter `/metrics`, Docker image C Shim delivery, and E17 graceful Helm uninstall (`pre-delete` drain).
> - **`INTEGRATION_PASS` (native upstream cluster E2E still `NATIVE_UNVERIFIED`)**: 4-vendor HAMi `v2.11.1` L1-B/C codecs & WAL coordinator, NVIDIA Mokka (`12eb12e`) strict-isolation L2 `.so` build, Ascend `libdcmi.so` (11 MindCluster ABI symbols + env-locked C11 client + E11 `driver_init_fail`), unified multi-vendor L2 hardware renderer, HMAC-signed CDI E15, and multi-vendor NRI.
> - **Locked Target Versions**: Kubernetes `v1.38.0` (Kind `v0.33.0` / K3s `v1.37.4+k3s1`), containerd `v2.4.3`, HAMi `v2.11.1`, NVIDIA Mokka `12eb12e`.
> - **Next**: Phase 3 (Cluster CRD Operator, K8s DRA `ResourceSlice` + `E16`, `kmock-capture` automated fidelity regression). See [docs/PROGRESS.md](docs/PROGRESS.md) for full tracking.

## Scope and Limitations

- Simulates accelerator software contracts for Kubernetes scheduling, observability, and fault-remediation testing. Compute execution, data movement, and real device performance benchmarking are outside the project scope.
- Native vendor component compatibility is qualified per vendor, component version, container runtime configuration, and validated capability level. MetaX and KunlunXin L2 profiles remain schema-gated pending Grade-B official SDK header acquisition (`mxsml.h`, `xpuml.h`).

## Supported Target Accelerators

- **NVIDIA GPU** — L1-A/B/C (`nvidia.com/gpu` + HAMi `v2.11.1` vGPU) + L2 via pinned NVIDIA Mokka (`12eb12e`) with compile-time fail-closed isolation patch
- **Huawei Ascend NPU** — L1-A/B/C (`huawei.com/Ascend910B4` + HAMi `v2.11.1` soft/template vNPU) + L2 Thin C `libdcmi.so` shim (MindCluster ABI aligned)
- **MetaX GPU** — L1-A/B/C (`metax-tech.com/gpu` whole-card + `metax-tech.com/sgpu` / `vcore` / `vmemory`) + experimental Grade-D `libmxsml.so` scaffold (L2 schema-gated)
- **KunlunXin XPU** — L1-A/B/C (`kunlunxin.com/xpu` whole-card + `kunlunxin.com/vxpu` / `vxpu-memory`) + experimental Grade-D `libxpuml.so` scaffold (L2 schema-gated)

## Target Test Scenarios

- Kubernetes scheduling & slicing (Device Plugin, HAMi/vGPU, Volcano, and planned Phase 3 DRA support)
- Observability & topology discovery (Unified L1 Exporter, and version-qualified native exporters in L2)
- Fault injection & remediation chain verification (`FaultEngine` with sequenced event log, `simulated` kernel log mode by default, E10/E11/E12/E18)
- Built-in multi-vendor `kmock-smi` CLI and version-qualified native vendor tooling

## Documentation

- [Overall Implementation Progress & E01–E18 Tracker](docs/PROGRESS.md)
- [Architecture Design & Vendor Contract Matrix (v2.1)](docs/architecture.md)
- [Native Consumer & Runtime Compatibility Matrix](docs/compatibility-matrix.md)
- [Phase 0 Exit Gate Verification Report](docs/phase0-report.md)
- [Phase 1 Completion & Acceptance Report (1A + 1B + 1C)](docs/phase1-report.md)
- [Phase 2 Delivery & Hardening Report](docs/phase2-report.md)
- [Locked Target Version & License Matrix](docs/vendors/version-matrix.yaml)
- [Vendor Contract Evidence Index](docs/vendors/evidence-index.yaml)
- [Domestic Accelerator SDK Acquisition Checklist](docs/vendors/acquisition-checklist.md)
