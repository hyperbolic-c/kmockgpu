# kmockgpu

[![CI](https://github.com/hyperbolic-c/kmockgpu/actions/workflows/ci.yml/badge.svg)](https://github.com/hyperbolic-c/kmockgpu/actions/workflows/ci.yml)

**`kmockgpu` 是一个面向 Kubernetes 的多厂商异构加速卡（GPU / NPU / XPU）软件契约模拟框架**，用于在 **纯 CPU 节点**（Kind / K3s / CI / 规模仿真集群）上端到端测试异构算力调度、共享切分、可观测性监控与故障自愈链路。

> **定位边界**：`kmockgpu` 聚焦于加速卡控制面与硬件软件契约（Device Plugin、HAMi vGPU/vNPU、Kubernetes DRA、Exporter 指标、故障传播、`*-smi` CLI 与受控 L2 硬件表面），**不执行真实算子计算、显存数据搬运或性能压测**。运行测试**零物理卡依赖**。

---

## 为什么选择 kmockgpu？

在构建 AI 基础设施与算力调度平台时，团队通常面临三个痛点：
1. **异构硬件稀缺且昂贵**：同时拥有 NVIDIA、华为昇腾、沐曦、昆仑芯物理卡用于日常开发和 CI 成本极高；
2. **故障与边界场景难以复现**：掉卡（`device_lost`）、PCI 总线消失（`device_bus_absent`）、驱动初始化失败（`driver_init_fail`）、双比特 ECC/Xid、节点锁竞态与 Agent 崩溃恢复在真机上极难可控触发；
3. **单一厂商 Mock 碎片化**：各厂商的 Device Plugin、HAMi 注解、指标命名与硬件拓扑差异大，难以在一套声明式配置里统一编排。

`kmockgpu` 用一套声明式模型（`MockNodeProfile` / 集群 CRD）与单一可信数据源（Allocation Ledger + FaultEngine），把四大厂商的调度、观测、故障与隔离能力统一到同一套云原生控制面中。

---

## 核心特性

- **多厂商异构同节点模拟**：支持在单个 CPU 节点上声明式混部 NVIDIA GPU、华为昇腾 Ascend NPU、沐曦 MetaX GPU 与百度昆仑芯 KunlunXin XPU，各池按资源级 `OwnershipPlan` 严格防冲突（Fail-Closed）。
- **全形态 Kubernetes 调度对接**：
  - **L1-A 整卡调度**：真实 kubelet `v1beta1` Device Plugin gRPC 注册、最坏态 `proto.Size()` 预算校验与 kubelet 重启自愈；
  - **L1-B/C HAMi 切分共享**：兼容上游 **HAMi `v2.11.1`** 节点注册、`<ts>,<ns>,<pod>` 节点锁与四阶段 WAL 事务协调（实测双 Pod 并发 `binpack` 共享同卡）；
  - **Kubernetes DRA (`resource.k8s.io/v1`)**：原生 `ResourceSlice` 发布、`DRAPluginServer`（`NodePrepareResources` / `NodeUnprepareResources`）、Agent HMAC 签名只读 CDI 注入与 `E16`（DRA / Device Plugin 同卡池互斥）校验。
- **内置可观测性与多厂商 CLI**：
  - **Unified L1 Exporter (`/metrics`)**：按厂商语义暴露 `DCGM_FI_DEV_*`、`npu_chip_info_*`、`mx_gpu_*`、`xpu_*` 与健康状态指标，与分配账本和故障引擎实时联动；
  - **内置 `kmock-smi`**：通过 `argv[0]` / `--vendor` 提供 `nvidia-smi` / `npu-smi` / `mx-smi` / `xpu-smi` 风格输出。
- **可控故障引擎与安全基线**：
  - 支持 `device_lost`、`device_bus_absent`、`driver_init_fail`、`ecc_double_bit`、`page_retirement`、`contained_error` 六类故障，支持单节点控制与集群级 `MockFaultPolicy`（含定时自动过期与多策略引用计数）；
  - 默认 `simulated` 隔离故障日志（零污染宿主机 `/dev/kmsg`），配套 Kubernetes `ValidatingAdmissionPolicy` 最小权限护栏、Helm `pre-delete` 优雅排空卸载，以及面向静态二进制的 Linux `>= 5.12` Mount API 安全 OCI Hook（`kmockgpu-procfs-hook`）。
- **L2 受控硬件表面与真机校准工具**：
  - 提供 NVIDIA Mokka (`12eb12e`) 严格隔离补丁与昇腾 `libdcmi.so`（MindCluster ABI 对齐）、`libmockfs.so` 通用拦截库；
  - 提供 `kmock-capture` 与 `kmockctl diff`，支持在真机一次性脱敏采集 Golden Snapshot 并做回归比对。

---

## 支持的加速卡矩阵

| 厂商 | L1-A 整卡资源 | L1-B/C HAMi `v2.11.1` | Kubernetes DRA | L2 管理库 Shim |
| :--- | :--- | :--- | :--- | :--- |
| **NVIDIA** | `nvidia.com/gpu` | vGPU 显存/算力切分（真集群 E2E 通过） | `gpu.nvidia.kmockgpu.io`（真集群 E2E 通过） | Mokka (`12eb12e`) 严格隔离 `.so` |
| **华为昇腾 Ascend** | `huawei.com/Ascend910B4` | 软切 / 模板硬切 + `memoryFactor` | `npu.ascend.kmockgpu.io` | 生产 env-locked `libdcmi.so`（MindCluster ABI） |
| **沐曦 MetaX** | `metax-tech.com/gpu` | 整卡 + `sgpu` / `vcore` / `vmemory` | `gpu.metax.kmockgpu.io` | 实验脚手架（需官方 `mxsml.h` 放开 L2） |
| **百度昆仑芯 KunlunXin** | `kunlunxin.com/xpu` | 整卡 + `vxpu` / `vxpu-memory` | `xpu.kunlun.kmockgpu.io` | 实验脚手架（需官方 `xpuml.h` 放开 L2） |

> 详细能力分级与运行时兼容边界（Kind / containerd / K3s / Linux 内核）见 [docs/compatibility-matrix.md](docs/compatibility-matrix.md)。

---

## 架构概览与组件

```mermaid
flowchart LR
  CRD["CRDs: MockAcceleratorProfile<br/>MockNodePool / MockFaultPolicy"] --> CTRL["kmockgpu-controller<br/>(Lease 选主 / 渲染配置 / 故障下发)"]
  CTRL -->|ConfigMap| AGENT["kmockgpu-agent (DaemonSet)<br/>Ledger(WAL) + FaultEngine + Reconciler"]
  AGENT -->|v1beta1 gRPC| DP["kubelet Device Plugin<br/>(L1-A 整卡 / L1-B HAMi)"]
  AGENT -->|dra/v1 gRPC + CDI| DRA["Kubernetes DRA<br/>(ResourceSlice / ResourceClaim)"]
  AGENT -->|/metrics| EXP["Unified L1 Exporter"]
  AGENT -->|Scoped RO UDS/Snapshot| NRI["kmockgpu-nri / procfs-hook<br/>(L2 容器注入与隔离)"]
```

| 二进制组件 | 职责 |
| :--- | :--- |
| **`kmockgpu-agent`** | 节点常驻 DaemonSet，维护设备拓扑、WAL 分配账本、故障引擎、Device Plugin / DRA / HAMi / Exporter 与只读 Scoped UDS |
| **`kmockgpu-controller`** | 集群级 CRD 控制器，按节点标签渲染 per-node Profile ConfigMap 并编排 `MockFaultPolicy` 生命周期 |
| **`kmockgpu-nri`** | containerd NRI 插件，负责 L2 容器受控设备视图注入与消费侧 CDI 校验 |
| **`kmockgpu-procfs-hook`** | 静态编译（`CGO_ENABLED=0`）安全 OCI Hook，基于 Linux `>= 5.12` Mount API 隔离注入 `/proc/driver` |
| **`kmockctl`** | 运维诊断 CLI：`doctor`（节点能力探测）、`validate` / `explain`（配置校验）、`fault`（故障注入/清除）、`diff`（Golden 回归比对） |
| **`kmock-smi`** | 内置多厂商只读监控命令行（支持 `nvidia` / `ascend` / `metax` / `kunlunxin`） |
| **`kmock-capture`** | 真机拓扑/指标脱敏采集与 Profile/Golden 生成工具 |

---

## 快速开始

### 1. 本地构建与配置校验

要求 Go `>= 1.24`（推荐与 `go.mod` 一致）：

```bash
# 编译全部 7 个二进制到 ./bin/
make build

# 探测本机运行时/内核能力（NRI、kubelet、Linux >= 5.12 Mount API）
./bin/kmockctl doctor

# 校验预设 Profile（含严格 Schema 与最坏态 ListAndWatch proto.Size() 预算）
./bin/kmockctl validate --profile profiles/four-vendor-l1-node.yaml
./bin/kmockctl explain  --profile profiles/four-vendor-l1-node.yaml
```

### 2. 在 Kind 集群部署（四厂商 L1-A 整卡示例）

```bash
# 创建本地 Kind 集群并构建加载镜像
kind create cluster --name kmockgpu-demo
docker build -t kmockgpu:local .
kind load docker-image kmockgpu:local --name kmockgpu-demo

# 创建节点 Profile ConfigMap 并通过 Helm 部署（启用最小权限 VAP）
kubectl create namespace kmockgpu-system
kubectl -n kmockgpu-system create configmap kmockgpu-node-profile \
  --from-file=profile.yaml=profiles/four-vendor-l1-node.yaml

helm install kmockgpu deploy/helm/kmockgpu \
  --namespace kmockgpu-system \
  --set image.repository=kmockgpu \
  --set image.tag=local \
  --set image.pullPolicy=Never \
  --set validatingAdmissionPolicy.enabled=true \
  --wait

# 查看节点上报的四大厂商可调度资源
kubectl get nodes -o jsonpath='{.items[0].status.capacity}'
```

### 3. 启用集群级 CRD 控制器 + Kubernetes DRA

```bash
helm install kmockgpu deploy/helm/kmockgpu \
  --namespace kmockgpu-system \
  --set image.repository=kmockgpu \
  --set image.tag=local \
  --set image.pullPolicy=Never \
  --set controller.enabled=true \
  --set dra.enabled=true \
  --set validatingAdmissionPolicy.enabled=true
```

随后应用 `MockAcceleratorProfile`、`MockNodePool`、`DeviceClass` 与 `MockFaultPolicy`（完整示例可参考 [.github/workflows/ci.yml](.github/workflows/ci.yml) 中的 `kind-phase3-crd-dra-e2e`）。

### 4. 优雅卸载（零残留）

```bash
# 触发 pre-delete Hook 排空 Controller 与 Agent，自动清理节点标签、注解与 ResourceSlice
helm uninstall kmockgpu -n kmockgpu-system --wait
```

---

## 预置 Profile 一览

| Profile 文件 | 场景说明 |
| :--- | :--- |
| [profiles/four-vendor-l1-node.yaml](profiles/four-vendor-l1-node.yaml) | 单节点 4 厂商混部（NVIDIA + Ascend + MetaX + KunlunXin 整卡 L1-A） |
| [profiles/nvidia-hami-l1b.yaml](profiles/nvidia-hami-l1b.yaml) | NVIDIA 2× A100-80GB HAMi `v2.11.1` 共享切分（20 虚拟槽位） |
| [profiles/dra-mixed-nvidia-ascend.yaml](profiles/dra-mixed-nvidia-ascend.yaml) | 同节点 NVIDIA H100（K8s DRA）+ Ascend 910B4（Device Plugin）`E16` 互斥共存 |
| [profiles/ascend-910b4-4x32g-l1.yaml](profiles/ascend-910b4-4x32g-l1.yaml) | 昇腾 4× Ascend910B4 32GB HAMi 切分配置 |
| [profiles/high-memory-8x80g-l1.yaml](profiles/high-memory-8x80g-l1.yaml) | 8× 80GB 高显存节点与 `memoryFactor` gRPC 预算压测配置（`E13`） |
| [profiles/metax-sgpu-l1b.yaml](profiles/metax-sgpu-l1b.yaml) | 沐曦 MetaX sGPU (`sgpu`/`vcore`/`vmemory`) HAMi L1-B 配置 |
| [profiles/kunlun-vxpu-l1b.yaml](profiles/kunlun-vxpu-l1b.yaml) | 昆仑芯 KunlunXin vXPU (`vxpu`/`vxpu-memory`) HAMi L1-B 配置 |
| [profiles/nvidia-l2-mixed-ascend-l1.yaml](profiles/nvidia-l2-mixed-ascend-l1.yaml) | NVIDIA L2 + Ascend L1 同节点混部（需 NRI 支持） |
| [profiles/ascend-l2-dcmi.yaml](profiles/ascend-l2-dcmi.yaml) | 昇腾 L2 `libdcmi.so` 硬件表面配置 |

---

## 文档导航

- **架构与设计**：[docs/architecture.md](docs/architecture.md)
- **兼容与验证矩阵**：[docs/compatibility-matrix.md](docs/compatibility-matrix.md)
- **实施进度与 E01–E18 验收追踪**：[docs/PROGRESS.md](docs/PROGRESS.md)
- **阶段报告**：[Phase 0](docs/phase0-report.md) · [Phase 1](docs/phase1-report.md) · [Phase 2](docs/phase2-report.md) · [Phase 3](docs/phase3-report.md) · [KWOK 规模评估](docs/phase3-kwok-evaluation.md)
- **厂商契约与取证清单**：[version-matrix.yaml](docs/vendors/version-matrix.yaml) · [evidence-index.yaml](docs/vendors/evidence-index.yaml) · [acquisition-checklist.md](docs/vendors/acquisition-checklist.md)
