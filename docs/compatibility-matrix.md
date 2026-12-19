# kmockgpu 原生消费者与运行时兼容版本矩阵（Phase 2）

> 更新日期：2026-12-19 | 锁定目标基线：Kubernetes `v1.38.0` / Kind `v0.33.0` (`v1.37.0`) / K3s `v1.37.4+k3s1` / containerd `v2.4.3` / HAMi `v2.11.1` / NVIDIA Mokka `12eb12e`

## 1. 四大厂商分层能力与证据状态矩阵

| 厂商 | L1-A 整卡调度 | L1-B/C HAMi 切分协议 | L2 硬件表面 & 管理库 Shim | 证据等级 | 验证状态 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **NVIDIA** | `nvidia.com/gpu` ✅ | `HAMi v2.11.1` vGPU (`gpumem`/`gpucores`/`gpumem-percentage`) ✅ | Mokka `12eb12e` 严格隔离补丁 (`libnvidia-ml.so.1`) + NRI/CDI ✅ | `[B]` | L1-A Kind **`E2E_PASS`**；L1-B/L2 **`INTEGRATION_PASS`**；Mokka `.so` CI 实编 **`PASS`** |
| **华为昇腾 Ascend** | `huawei.com/Ascend910B4` ✅ | `HAMi v2.11.1` 软切 `hami-vnpu-core`（固定 100 核）+ 硬切模板 + `memoryFactor` 双向换算 ✅ | `libdcmi.so` Thin C Shim (`libkmock_client.a`) + 统一 PCI/chardev + CDI E15 护栏 ✅ | `[B]` | L1-A Kind **`E2E_PASS`**；L1-B/L2 `libdcmi.so` C-Go 实测 **`INTEGRATION_PASS`** |
| **沐曦 MetaX** | `metax-tech.com/gpu` ✅ | 独立整卡 Codec（拓扑矩阵）+ **独立 sGPU Codec** (`vcore`/`vmemory` 截断规则/QoS 枚举/`online`/`offline`) ✅ | `libmxsml.so` 实验脚手架（**`fidelity: l2` 在 Schema 门禁中锁定拒绝，待官方 `mxsml.h` 取证升级至 Grade B**） | HAMi `[B]` / Shim `[D]` | L1-A Kind **`E2E_PASS`**；L1-B/C **`INTEGRATION_PASS`** |
| **百度昆仑芯 KunlunXin** | `kunlunxin.com/xpu` ✅ | 独立整卡 Codec (`use/nouse-gpuuuid`, `BAIDU_COM_DEVICE_IDX`) + **独立 vXPU Codec** (`vxpu-memory` 粒度、严禁混同 SR-IOV VF) ✅ | `libxpuml.so` 实验脚手架（**`fidelity: l2` 在 Schema 门禁中锁定拒绝，待官方 `xpuml.h` 取证升级至 Grade B**） | HAMi `[B]` / Shim `[D]` | L1-A Kind **`E2E_PASS`**；L1-B/C **`INTEGRATION_PASS`** |

## 2. 容器运行时与内核兼容边界（§5.4）

| 运行环境 | 版本基线 | L1-A/B/C | L2 (`raw` NRI) | L2 (`raw/cdi` + E15) | 探测与降级策略 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Kind (containerd 2.x)** | Kind `v0.33.0` / containerd `v2.4.3` | ✅ | ✅ | ✅ | NRI 默认启用，`kmockctl doctor` 推荐 `raw/cdi` |
| **containerd 2.0.x** | `2.0.0 ~ 2.0.x` | ✅ | ✅ | ❌（强制降级 `raw`） | 规避 2.0.x NRI 请求 CDI 丢设备缺陷 |
| **containerd 1.7.x** | `>= 1.7.30`（需显式开 NRI） | ✅ | 仅开启 NRI 时 ✅ | 需 `1.7.30+` | 未开启 NRI 时拒绝无隔离 L2 注入 |
| **K3s（嵌入式 containerd）** | `v1.37.4+k3s1` | ✅ 分级验证 | 实测 NRI Socket 存在时 ✅ | 实测 `>=2.1` + NRI 时 ✅ | 绝不以 Mutating Webhook 伪装替代分配后交付（`E14`） |
| **Linux 内核 `< 5.12`** | `< 5.12` | ✅ | PCI overlay ✅ / `procfs-hook` ❌ | 同左 | Go 直接 syscall 消费者提示 `/proc` 注入不可用；C 消费者可用 `libmockfs.so` |
| **Linux 内核 `>= 5.12`** | `5.12+` / `6.x` | ✅ | ✅ (`overlayfs` + `procfs-hook`) | ✅ | 支持 `openat2`/`open_tree`/`mount_setattr`/`move_mount` |

## 3. 原生消费者组件兼容目标清单

| 原生消费者 | 消费接口 | kmockgpu 交付面 | 权限与视图边界 |
| :--- | :--- | :--- | :--- |
| `nvidia-device-plugin` / `dcgm-exporter` | `libnvidia-ml.so.1` + `/dev/nvidia*` | Mokka 严格隔离 `.so` + 只读 `ManagementView` | 必须匹配 `(Namespace, ServiceAccount, LabelSelector)` 白名单 |
| `ascend-device-plugin` / `npu-exporter` | `libdcmi.so` + `/dev/davinci*` + `/usr/local/Ascend/driver/version.info` | `shims/ascend/libdcmi.so` + 统一 L2 硬件树 + 只读 `ManagementView` | 同上；普通业务 Pod 仅见 `AllocationView` 或 `EmptyView` |
| `HAMi` (`v2.11.1`) | Node/Pod 注解 + Device Plugin gRPC | 四厂商生产级 `HAMiCodec` + `TxCoordinator` WAL + CEL `ValidatingAdmissionPolicy` | 默认关闭 `pods` RBAC；开启 L1-B 时配对 VAP 限制至本节点 |
| 外部自愈控制器（NVSentinel / MindCluster） | Exporter `/metrics` + `FaultEvent` 序号日志 | `FaultEngine` (`EventsSince` 独立游标) + `UnavailableAllocatedQuota` 核算 | `kmockgpu` 严禁自发驱逐业务 Pod，仅上报故障并响应 Pod 终止释放 |
