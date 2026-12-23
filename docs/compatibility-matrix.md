# kmockgpu 原生消费者与运行时兼容版本矩阵（Phase 3 全绿基线）

> 更新日期：2026-12-23 | 基线提交：`fac58a8` | CI 验证：[Run #51334959877](https://github.com/hyperbolic-c/kmockgpu/actions/runs/51334959877)（**8/8 Job PASS**）
> 锁定目标基线：Kubernetes `v1.38.0` / Kind `v0.33.0` (`v1.37.0`) / K3s（禁用 NRI `E14`） / containerd `v2.4.3` / HAMi `v2.11.1` / NVIDIA Mokka `12eb12e`
>
> **状态分级声明（严格区分，禁止混同）**：
> - `E2E_PASS`：已在真实 Kind / K3s Kubernetes 集群 CI 中端到端实测通过；
> - `INTEGRATION_PASS`：已在进程内/真实 UDS/真实 C `.so` `dlopen` 集成测试与 Linux `-race` CI 中实测通过；
> - `NATIVE_UNVERIFIED`：协议/ABI 已按上游源码与头文件对齐并接入运行时，但尚未在 CI 中拉起对应上游专有/商业组件镜像做黑盒联调。

## 1. 四大厂商分层能力、接线状态与验证状态矩阵

| 厂商 | L1-A 整卡调度 | L1-B/C HAMi 切分协议 | Kubernetes DRA (`v1`) | L2 硬件表面 & 管理库 Shim | 证据等级 | 当前真实状态 |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **NVIDIA** | `nvidia.com/gpu` | `HAMi v2.11.1` vGPU（`count=maxInstances` + `mode=hami-core` + `<ts>,<ns>,<pod>` 锁兼容） | `gpu.nvidia.kmockgpu.io` (`ResourceSlice` + `NodePrepareResources` + CDI) | Mokka `12eb12e` 严格隔离 `.so` + NRI/CDI | `[B]` | L1-A **`E2E_PASS`**；真实 HAMi `v2.11.1` 并发共享 **`E2E_PASS`**；真集群 DRA `ResourceClaim` **`E2E_PASS`**；Mokka `.so` 实编 **`PASS`**；真 containerd NRI L2 **`NATIVE_UNVERIFIED`** |
| **华为昇腾 Ascend** | `huawei.com/Ascend910B4` | `HAMi v2.11.1` 软切/硬切 + `memoryFactor` | `npu.ascend.kmockgpu.io` | 生产 env-locked `libdcmi.so`（MindCluster 11 符号 & 112B/100B 布局）+ 统一硬件树 + HMAC CDI E15 | `[B]`（核心 ABI） | L1-A & E16 共存 **`E2E_PASS`**；`libdcmi.so` C-Go ABI & E11 **`INTEGRATION_PASS`**；真实 `ascend-device-plugin`/`npu-exporter` **`NATIVE_UNVERIFIED`** |
| **沐曦 MetaX** | `metax-tech.com/gpu` | 独立整卡 + sGPU (`sgpu`/`vcore`/`vmemory` 全资源注册、`sgpu-qos-policy`、位置分段) | `gpu.metax.kmockgpu.io` | `libmxsml.so` 实验脚手架（**Schema 门禁严格拒绝 `fidelity: l2`**） | HAMi `[B]` / Shim `[D]` | L1-A **`E2E_PASS`**；L1-B/C **`INTEGRATION_PASS`**；真实 MetaX HAMi/Shim **`NATIVE_UNVERIFIED`** |
| **百度昆仑芯 KunlunXin** | `kunlunxin.com/xpu` | 独立整卡 (`use/nouse-gpuuuid`, `BAIDU_COM_DEVICE_IDX`) + vXPU (`vxpu`/`vxpu-memory` 全注册、反 SR-IOV VF 混同) | `xpu.kunlun.kmockgpu.io` | `libxpuml.so` 实验脚手架（**Schema 门禁严格拒绝 `fidelity: l2`**） | HAMi `[B]` / Shim `[D]` | L1-A **`E2E_PASS`**；L1-B/C **`INTEGRATION_PASS`**；真实 Kunlun HAMi/Shim **`NATIVE_UNVERIFIED`** |

## 2. 运行时与内核兼容边界（§5.4）

| 运行环境 | 版本基线 | L1-A/B/C | Kubernetes DRA | L2 (`raw` / `raw/cdi` NRI) | 当前验证状态 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Kind (containerd 2.x)** | Kind `v0.33.0` / K8s `v1.37.0` / containerd `2.x` | ✅ | ✅ | 支持（需启 NRI） | L1-A / HAMi `v2.11.1` / CRD Controller + DRA **`E2E_PASS`**；L2 真 containerd NRI **`NATIVE_UNVERIFIED`** |
| **containerd 2.0.x** | `2.0.0 ~ 2.0.x` | ✅ | ✅ | `raw`（强制降级避开 2.0.x NRI+CDI 缺陷） | 逻辑 **`UNIT_PASS`** |
| **K3s（嵌入式 containerd，无 NRI）** | K3s `stable`（显式禁用 NRI） | ✅ | 支持 | ❌（Fail-Closed 拒绝） | **`E2E_PASS`**（CI `k3s-e14-e2e` 实测 L1-A 通过 + `kmockctl doctor` `CAPABILITY REJECTED` 拒绝 L2） |
| **Linux 内核 `>= 5.12`** | `5.12+` / `6.x` | ✅ | ✅ | 静态 `kmockgpu-procfs-hook`（`openat2` + `open_tree` + `mount_setattr` + `move_mount` + `/proc/<pid>/root` `PROC_SUPER_MAGIC` 校验） | 静态编译 (`CGO_ENABLED=0`)、Linux `--probe` 与安全隔离单测 **`INTEGRATION_PASS`**；真容器 `/proc/driver` 挂载实测 **`NATIVE_UNVERIFIED`** |
