# Phase 3: KWOK Sharded Data-Plane Cost & Architecture Evaluation

> **Reference**: [architecture.md](architecture.md) §7 Phase 3 | **Assumption-Driven Estimator & HRW Planner**: [sharding.go](../pkg/scale/sharding.go)

---

## 1. Objective & Methodology

Before introducing a dedicated KWOK virtual-node data plane into `kmockgpu`, evaluate **assumption-driven** control-plane budgets across **API Server write QPS**, **etcd object count & byte footprint**, **aggregate Agent/Controller RAM**, and **Prometheus time-series cardinality** for clusters ranging from **50 to 5,000 simulated GPU/NPU nodes (8 cards/node, 16 pods/node, 30s sync interval)**.

> [!NOTE]
> All figures below are assumption-driven model estimates computed by `scale.EstimateScale()` (not live 5,000-node cluster measurements). In controller-managed mode, `KubeStore.UpsertNodeProfileConfigMap` skips no-op updates when ConfigMap `profile.yaml` and labels are unchanged, avoiding steady-state O(N) write amplification.

---

## 2. Quantitative Sizing Matrix (8 Accelerators/Node, 16 Pods/Node, 30s Sync)

| Cluster Scale | Operating Mode | Replicas / Shards | Metric Series (Per-Card vs Aggregated) | etcd Objects | Steady Write QPS | Aggregate RAM (MiB / GiB) | Verdict |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **50 nodes** (400 cards) | `daemonset-l1a` | 50 | 2,500 | 100 | 0.3 QPS | 1,900 MiB (~1.86 GiB) | **DaemonSet Recommended** |
| **50 nodes** (400 cards) | `daemonset-l1b-hami` | 50 | 2,500 | 900 | 4.3 QPS | 2,800 MiB (~2.73 GiB) | **DaemonSet Recommended** |
| **50 nodes** (400 cards) | `daemonset-dra` | 50 | 2,500 | 900 | 3.0 QPS | 2,400 MiB (~2.34 GiB) | **DaemonSet Recommended** |
| **500 nodes** (4,000 cards) | `daemonset-l1b-hami` | 500 | 25,000 | 9,000 | 43.3 QPS | 28,000 MiB (~27.34 GiB) | Borderline; monitor etcd & HAMi handshake churn |
| **500 nodes** (4,000 cards) | `kwok-sharded` | **2** | 25,000 (3,000 agg) | 1,004 | **1.9 QPS** | 340 MiB (~0.33 GiB) | **Optimal for Scheduler Scale Tests** |
| **2,000 nodes** (16,000 cards) | `daemonset-l1b-hami` | 2,000 | 100,000 | 36,000 | 173.3 QPS | 112,000 MiB (~109.38 GiB) | **Exceeds RAM & QPS thresholds** |
| **2,000 nodes** (16,000 cards) | `kwok-sharded` | **8** | 12,000 (agg) | 4,016 | **7.5 QPS** | 1,360 MiB (~1.33 GiB) | **KWOK Sharded Recommended** |
| **5,000 nodes** (40,000 cards) | `kwok-sharded` | **20** | 30,000 (agg) | 10,040 | **18.7 QPS** | 3,400 MiB (~3.32 GiB) | **KWOK Sharded Recommended** |

---

## 3. Sharding Characteristics & Limitations (`pkg/scale/sharding.go`)

1. **Rendezvous (HRW) Hashing (`AssignShard` / `PlanShards`)**:
   - Targets an **average** of ~250 virtual nodes per shard; actual peak shard occupancy under HRW hashing for `kwok-gpu-node-%04d` is **255** (500 nodes / 2 shards), **280** (2,000 nodes / 8 shards), and **276** (5,000 nodes / 20 shards).
   - Provides deterministic non-overlapping ownership **for a fixed shard membership** and minimal remapping (`~1/(S+1)`) on scale-out.
   - **Important fencing note**: During rolling membership transitions (e.g., scaling from `S` to `S+1`), distributed fencing (Lease + membership epoch) is required before claiming strict split-brain prevention across transient overlaps.
2. **Cardinality Guard (`DisablePerCardMetrics`)**:
   - Above `100,000` Prometheus time series, switch the sharded exporter to node-aggregated gauges (`6` series/node -> `12,000` series at 2,000 nodes).
3. **Clear Fidelity Boundary**:
   - **Use DaemonSet (`kmockgpu-agent` + optional `kmockgpu-nri`)** for `<= 100` nodes or whenever testing real kubelet `Allocate()`, containerd NRI/CDI, `libdcmi.so` / Mokka L2, or `*-smi` inside real containers.
   - **Use KWOK Sharded Data Plane** for `> 500` node scheduling / DRA `ResourceSlice` / Volcano / HAMi throughput & scale benchmarks.
