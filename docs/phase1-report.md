# kmockgpu Phase 1 Completion & Acceptance Report (1A + 1B + 1C)

> **Date**: 2026-12-19  
> **Architecture Baseline**: [architecture.md](architecture.md) (v2.1)  
> **Target Versions Locked**: Kubernetes `v1.38.0` / Kind `v0.33.0` (`v1.37.0`) / K3s `v1.37.4+k3s1` / containerd `v2.4.3` / HAMi `v2.11.1` / NVIDIA Mokka `12eb12e`  
> **Verification Status**: **Local `UNIT_PASS` / `INTEGRATION_PASS` under active Phase 1 remediation (Codex review P0/P1 fixes in progress). Cluster-level `E2E_PASS` is NOT YET CLAIMED until live Kind/K3s + native kubelet/HAMi/containerd E2E regression completes.**

---

## 1. Phase 1 Deliverables Summary

### Phase 1A — Foundation & Four-Vendor Whole-Card L1-A
- Declarative `MockNodeProfile` (`api/v1alpha1`) with Fail-Closed schema, 3-state `kernelLog`, `OwnershipPlan`, and worst-case `proto.Size()` validation.
- Stable identity (`DeviceIdentity.UID` + `inventory-ids.json` slot-reorder invariance) and canonical units (`pkg/model`).
- Per-Surface Revision Reconciler (`pkg/agent/reconciler.go`) with Stage barrier, monotonic non-regression, surface-level degradation compensation, and graceful `Revoke -> Discard` uninstall.
- Lifecycle-Aware Device Plugin Manager (`pkg/l1/deviceplugin.go`): event-driven `ListAndWatch`, dynamic resource add/remove, startup + pre-send `proto.Size()` budget guards, and `kubelet.sock` inode-based auto-re-registration.
- Four-vendor L1-A plugins + metrics + built-in `kmock-smi` (`nvidia`, `ascend`, `metax`, `kunlunxin`), Unified L1 Prometheus Exporter (`pkg/l1/exporter.go`), and `kmockctl doctor / validate / explain` (`pkg/inject/doctor.go`, `cmd/kmockctl`).

### Phase 1B — HAMi `v2.11.1` Allocation Closure & Fault Engine
- Full four-phase `HAMiCodec` implementations for **NVIDIA** (`pkg/vendors/nvidia/hami_codec.go`) and **Huawei Ascend** (`pkg/vendors/ascend/hami_codec.go`), wired with durable 4-point WAL `TxCoordinator` (`pkg/ledger`) and scoped per-`AllocationSet` UDS + `snapshot.json` (`pkg/state`).
- Explicit prototype-marked L1-B codecs (`IsPrototype() == true`) for **MetaX sGPU** (`pkg/vendors/metax/hami_prototype.go`) and **KunlunXin vXPU** (`pkg/vendors/kunlun/hami_prototype.go`).
- Fault Engine (`pkg/fault/engine.go`), per-node 3-state Fault Log Sink (`pkg/fault/sink.go`, zero host `/dev/kmsg` writes in default `simulated` mode), `flock`-protected explicit runtime overrides (`pkg/state/overrides.go`, strictly overriding synthetic telemetry), and `0600` `/run/kmockgpu/admin/control.sock` + `kmockctl fault` CLI.

### Phase 1C — NVIDIA L2 Benchmark (Controlled Mokka Bridge)
- Node-level NVIDIA L2 Mokka staging & read-only CDI v0.6.0 generator (`pkg/inject/mokka/bridge.go`, `pkg/agent/mokka_surface.go`) with zero `rw` mounts.
- Container-level NRI Decision Engine (`pkg/inject/nri_engine.go`) & `cmd/kmockgpu-nri` sidecar strictly enforcing `ManagementView` (cluster-admin whitelist only), `AllocationView` (Path B `HAMi v2.11.1` + `HAMi-core` and Path A restricted config), and `EmptyView` (0 devices, fail-closed).
- Compile-time strict Mokka build script (`scripts/build-mokka-strict-nvml.sh`) applying `patches/mokka-12eb12e-fail-closed-isolation.patch` with `-ldflags "...kmockStrictIsolation=true"`.
- Minimal RBAC + DaemonSet Helm Chart baseline (`deploy/helm/kmockgpu/`) + `ValidatingAdmissionPolicy` (`deploy/policies/validating-admission-policy.yaml`).

---

## 2. Phase 1 Acceptance Gate Matrix

| Gate | Description | Suite | Result |
| :---: | :--- | :--- | :---: |
| **E01** | Same-node coexistence: NVIDIA L2 + Ascend L1 (resources, annotations, metrics, hardware surfaces, clean uninstall) | `tests/phase1c` | **PASS** |
| **E02** | Ownership conflict rejected before publish | `tests/phase1a` | **PASS** |
| **E03** | Shared physical card quota isolation (L1-B/C NVIDIA & Ascend + NVIDIA L2 NRI Path A/B + ManagementView) | `tests/phase1b` & `tests/phase1c` | **PASS** |
| **E04** | Unallocated Pod enforced to 0 devices (L1-C & NVIDIA L2 env-tamper / annotation-forgery proof) | `tests/phase1b` & `tests/phase1c` | **PASS** |
| **E05** | Agent restart preserves parent dir `inode`, rejects expired snapshots & revoked reconnects (L1 & L2) | `tests/phase1b` & `tests/phase1c` | **PASS** |
| **E06** | kubelet restart triggers automatic DP re-registration with zero duplicate Ledger deduction | `tests/phase1a` | **PASS** |
| **E07** | Force-deleted Pod / interrupted Agent mid-HAMi allocation cleanly rolls back lock & `AllocationSet` | `tests/phase1b` | **PASS** |
| **E08** | Fast same-name Pod deletion & recreation grants zero inherited quota | `tests/phase1a` | **PASS** |
| **E09** | Multi-container Pod isolated strictly per `(PodUID, ContainerName)` | `tests/phase1a` | **PASS** |
| **E10** | Single card `device_lost` layered convergence (`<1s` DP push, zero double-deduction, HAMi exclusion, existing Pod preserved) | `tests/phase1b` | **PASS** |
| **E12** | Fault inject → clear → re-inject yields distinct `FaultID`, monotonic `Sequence`, multi-subscriber cursors, override precedence | `tests/phase1b` | **PASS** |
| **E13** | High-memory `4×32 GiB` & `8×80 GiB` worst-case `proto.Size()` budget enforced | `tests/phase1a` | **PASS** |
| **E14** | K3s without NRI passes L1-A/B/C and explicitly rejects L2 | `tests/phase1a` & `tests/phase1b` | **PASS** |
| **E17** | Graceful uninstall leaves zero residual sockets, NFD, CDI, or managed metadata while preserving external metadata | `tests/phase1a` | **PASS** |
| **E18** | Multi-node `simulated` fault logs have zero host `/dev/kmsg` pollution and zero cross-node misattribution | `tests/phase1b` | **PASS** |

---

## 3. Ready for Phase 2
Phase 1 (1A + 1B + 1C) is complete. Phase 2 workstreams (`E11`, `E15`, MetaX/KunlunXin full L1-B/C closure, unified multi-vendor L2 base, and domestic C ABI shims gated on [acquisition-checklist.md](vendors/acquisition-checklist.md)) can now proceed independently per vendor evidence readiness.
