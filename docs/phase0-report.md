# kmockgpu Phase 0 Exit Gate Verification Report

> **Date**: 2026-12-19  
> **Architecture Baseline**: `docs/architecture.md` (v2.1)  
> **Cluster / Ecosystem Target Baseline**: Latest Stable (`Kubernetes v1.38.0` / `Kind v0.33.0` (`kindest/node:v1.37.0`) / `K3s v1.37.4+k3s1` / `containerd v2.4.3` / `HAMi v2.11.1` / `NVIDIA Mokka@12eb12e`)  
> **Gate Verdict**: **Local prototype & subprocess `UNIT_PASS` / `INTEGRATION_PASS` (cluster-level `E2E_PASS` requires live Kind/K3s + native Mokka `.so` + API Server CEL execution; see Phase 1 remediation).**

---

## 1. Locked Dependencies & Evidence Artifacts

| Artifact | Path | Purpose |
| :--- | :--- | :--- |
| Locked Version & License Matrix | [version-matrix.yaml](vendors/version-matrix.yaml) | Locks latest stable K8s (`v1.38.0`), containerd (`v2.4.3`), Kind (`v0.33.0`), K3s (`v1.37.4+k3s1`), HAMi (`v2.11.1`), Mokka (`12eb12e`) & SPDX licenses |
| Vendor Contract Evidence Index | [evidence-index.yaml](vendors/evidence-index.yaml) | Grades NVIDIA / Ascend / MetaX / KunlunXin contracts (A/B/C/D) with exact upstream source citations |
| Domestic SDK Acquisition Checklist | [acquisition-checklist.md](vendors/acquisition-checklist.md) | Hard acquisition gate (`dcmi_interface_api.h`, `mxsml.h`, `xpuml.h`, native images) for Phase 2 L2 |
| Mokka Fail-Closed Patch | [mokka-12eb12e-fail-closed-isolation.patch](../patches/mokka-12eb12e-fail-closed-isolation.patch) | Minimal 4-hunk patch verified with `git apply --check` against `NVIDIA/k8s-test-infra@12eb12e` |
| Agent ValidatingAdmissionPolicy | [validating-admission-policy.yaml](../deploy/policies/validating-admission-policy.yaml) | K8s ≥ 1.30 GA CEL admission policy scoping `kmockgpu-agent` patches to own node & approved annotation prefixes |

---

## 2. Phase 0 Exit Gate Results (`P0-T01` ~ `P0-T10`)

| Gate | Verification Item | Prototype Package | Test Case | Result |
| :---: | :--- | :--- | :--- | :---: |
| **P0-T01** | HAMi multi-resource allocation transaction (all 6 kubelet call orders + concurrent calls) | `pkg/ledger` | `TestP0_T01_HAMiMultiResourceTransaction` | **PASS** |
| **P0-T02** | Allocation crash recovery (4-point WAL, partial-line SIGKILL resilience, lock `PodUID+LockGeneration`) | `pkg/ledger` | `TestP0_T02_AllocationCrashRecovery` | **PASS** |
| **P0-T03** | Same-name Pod fast recreation (`PodResources v1` lag → `Unresolved` isolation) | `pkg/ledger` | `TestP0_T03_SameNamePodFastRecreation` | **PASS** |
| **P0-T04** | Mokka `EmptyView` hard isolation (env tampering, missing config, 0 `/dev/nvidia*`, repeated `Init()`) | `pkg/inject/mokka` + `patches/` | `TestP0_T04_MokkaEmptyViewHardIsolation` | **PASS** |
| **P0-T05** | Mokka shared-GPU quota isolation (Path A restricted config + Path B HAMi `v2.11.1` `HAMi-core` + `ManagementView`) | `pkg/inject/mokka` | `TestP0_T05_MokkaSharedGPUQuotaIsolation` | **PASS** |
| **P0-T06** | Mokka config dir write protection (`ro` mount, `0555`/`0444`, `ErrNoPermission` on reset) | `pkg/inject/mokka` + `patches/` | `TestP0_T06_MokkaConfigDirWriteProtection` | **PASS** |
| **P0-T07** | Ascend `memoryFactor` end-to-end conversion (`HAMi v2.11.1` dual-format YAML, whole/soft/hard, worst-case `proto.Size()`) | `pkg/vendors/ascend` + `pkg/l1` | `TestP0_T07_AscendMemoryFactorAndWorstCaseProtoBudget` | **PASS** |
| **P0-T08** | Per-healthy-card fault accounting (idle/allocated/shared cards, `device_lost` vs `device_bus_absent`, `FaultEvent` cursor) | `pkg/fault` + `pkg/model` | `TestP0_T08_PerCardFaultAccounting` | **PASS** |
| **P0-T09** | UDS restart & revocation (real subprocess `SIGKILL`, `stat.Ino` parent dir inode preserved, expired snapshot fail-closed, live conn drop + restart refusal) | `pkg/state` | `TestP0_T09_UDSRestartInodeAndRevocation` | **PASS** |
| **P0-T10** | RBAC, `ManagementView` whitelist, `ValidatingAdmissionPolicy` & `OwnershipPlan` conflict checks | `pkg/security` + `pkg/ownership` | `TestP0_T10_SecurityRBACAndAdmissionMatrix` | **PASS** |

---

## 3. Key Architectural Findings & Decisions Frozen by Phase 0

1. **Unmodified Mokka `12eb12e` 4th Isolation Hole Confirmed & Closed (`P0-T04 / P0-T06`)**:
   - Source audit confirmed that in addition to `DefaultConfig()` (`config.go:69`), `detectVisibleDevicesAt()` (`engine.go:851`), and `rw` config mounts (`adjust.go:236`), **`yamlDeviceCount()` (`config.go:1242-1250`) also returns 8 GPUs when `num_devices: 0` and `devices: []`**.
   - Furthermore, relying purely on an env var (`KMOCKGPU_STRICT_ISOLATION=1`) can be bypassed if an untrusted container unsets it before `nvmlInit()`.
   - **Decision**: Build Mokka's `libnvidia-ml.so.1` with [mokka-12eb12e-fail-closed-isolation.patch](../patches/mokka-12eb12e-fail-closed-isolation.patch) and link-time `-ldflags "-X github.com/NVIDIA/k8s-test-infra/pkg/gpu/mocknvml/engine.kmockStrictIsolation=true"`, making fail-closed isolation unforgeable from container env vars.
2. **Mokka Shared-GPU Quota Route Decision (`P0-T05`)**:
   - Both **Path A** (per-`AllocationSet` restricted `config.yaml` directly cropping container memory/core) and **Path B** (pinned `HAMi v2.11.1` + `HAMi-core` `libvgpu.so` over read-only per-`AllocationSet` Mokka config) passed verification while preserving uncropped `ManagementView`.
   - **Decision**: Support **Path B** as the primary NVIDIA L2 + HAMi native integration path (matching Mokka's already-validated HAMi `2.11.x` stack, now with read-only per-`AllocationSet` config dirs), and keep **Path A** available for lightweight/non-glibc workload containers where `HAMi-core` `LD_PRELOAD` is undesirable.
3. **Ascend `ListAndWatchResponse` Worst-Case `proto.Size()` Discovery (`P0-T07`)**:
   - Real `protowire` serialization revealed that descriptive IDs (`ascend-Ascend910B4-mem-65535`) with `Unhealthy` + `TopologyInfo` pushed `4 × 32 GiB @ memoryFactor=2` (`65,536` units) to **`3,200,154` bytes (`3.05 MiB`)**, exceeding the `3 MiB` (`3,145,728` bytes) safe budget!
   - Switching virtual memory pool IDs to compact deterministic hex (`m-%x`) reduced the exact worst-case wire size to **`1,765,104` bytes (`1.68 MiB`)** while `memoryFactor=1` (`131,072` units) remains properly rejected fail-closed.
   - **Decision**: Mandate compact deterministic hex IDs (`m-%x` / `c-%x`) for high-cardinality virtual resource pools in Phase 1A's Lifecycle-Aware Device Plugin.

---

## 4. Readiness for Phase 1A Freeze

- **Ready to start Phase 1A immediately**: Core Go module (`github.com/hyperbolic-c/kmockgpu`), canonical models, `OwnershipPlan` validator, WAL Ledger + `TxCoordinator`, Fault Engine, Scoped UDS Server, Worst-Case Protobuf Budgeter, and Ascend `HAMi v2.11.1` Codec are implemented and verified with `-race`.
- **Non-blocking external prerequisites for later E2E / Phase 2**:
  - Install `kind v0.33.0` + `helm` on the test host (or CI runner) to execute live cluster E2E suites (`E01`–`E18`) in Phase 1A/1B/1C.
  - Collect domestic vendor SDK headers & native images per [acquisition-checklist.md](vendors/acquisition-checklist.md) before starting Phase 2 domestic L2 C shims.
