# kmockgpu 原生消费者与运行时兼容版本矩阵（Phase 2 加固基线）

> 更新日期：2026-12-20 | 锁定目标基线：Kubernetes `v1.38.0` / Kind `v0.33.0` (`v1.37.0`) / K3s `v1.37.4+k3s1` / containerd `v2.4.3` / HAMi `v2.11.1` / NVIDIA Mokka `12eb12e`
>
> **状态分级声明（严格区分，禁止混同）**：
> - `E2E_PASS`：已在真实 Kind Kubernetes 集群 CI 中端到端实测通过；
> - `INTEGRATION_PASS`：已在进程内/真实 UDS/真实 C `.so` `dlopen` 集成测试与 Linux `-race` CI 中实测通过；
> - `NATIVE_UNVERIFIED`：协议/ABI 已按上游源码与头文件对齐并接入运行时，但尚未在 CI 中拉起真实上游原生组件镜像（HAMi scheduler / `ascend-device-plugin` / `npu-exporter` / K3s）做黑盒联调。

## 1. 四大厂商分层能力、接线状态与验证状态矩阵

| 厂商 | L1-A 整卡调度 | L1-B/C HAMi 切分协议 | L2 硬件表面 & 管理库 Shim | 证据等级 | 当前真实状态 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **NVIDIA** | `nvidia.com/gpu` | `HAMi v2.11.1` vGPU | Mokka `12eb12e` 严格隔离 `.so` + NRI/CDI | `[B]` | L1-A **`E2E_PASS`**；Mokka `.so` 实编 **`PASS`**；HAMi/原生组件联调 **`NATIVE_UNVERIFIED`** |
| **华为昇腾 Ascend** | `huawei.com/Ascend910B4` | `HAMi v2.11.1` 软切/硬切 + `memoryFactor` | 生产 env-locked `libdcmi.so`（已补全 MindCluster 11 核心符号 & 112B/100B 布局）+ 统一硬件树 + HMAC CDI E15 | `[B]`（核心 ABI） | L1-A **`E2E_PASS`**；`libdcmi.so` C-Go ABI & E11 **`INTEGRATION_PASS`**；真实 `ascend-device-plugin`/`npu-exporter` **`NATIVE_UNVERIFIED`** |
| **沐曦 MetaX** | `metax-tech.com/gpu` | 独立整卡 + sGPU (`sgpu`/`vcore`/`vmemory` 全资源注册、`sgpu-qos-policy`、位置分段) | `libmxsml.so` 实验脚手架（**Schema 门禁严格拒绝 `fidelity: l2`**） | HAMi `[B]` / Shim `[D]` | L1-A **`E2E_PASS`**；L1-B/C **`INTEGRATION_PASS`**；真实 HAMi 调度器 **`NATIVE_UNVERIFIED`** |
| **百度昆仑芯 KunlunXin** | `kunlunxin.com/xpu` | 独立整卡 (`use/nouse-gpuuuid`, `BAIDU_COM_DEVICE_IDX`) + vXPU (`vxpu`/`vxpu-memory` 全注册、反 SR-IOV VF 混同) | `libxpuml.so` 实验脚手架（**Schema 门禁严格拒绝 `fidelity: l2`**） | HAMi `[B]` / Shim `[D]` | L1-A **`E2E_PASS`**；L1-B/C **`INTEGRATION_PASS`**；真实 HAMi 调度器 **`NATIVE_UNVERIFIED`** |

## 2. 运行时与内核兼容边界（§5.4）

| 运行环境 | 版本基线 | L1-A/B/C | L2 (`raw` NRI) | L2 (`raw/cdi` + E15) | 当前验证状态 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Kind (containerd 2.x)** | Kind `v0.33.0` / containerd `v2.4.3` | ✅ | 支持（需启 NRI） | 支持（需启 NRI） | L1-A **`E2E_PASS`**；L2 真 containerd NRI **`NATIVE_UNVERIFIED`** |
| **containerd 2.0.x** | `2.0.0 ~ 2.0.x` | ✅ | ✅ | ❌（强制降级 `raw`） | 逻辑 **`UNIT_PASS`** |
| **K3s（嵌入式 containerd）** | `v1.37.4+k3s1` | ✅ 分级验证 | 实测 NRI Socket 存在时 ✅ | 实测 `>=2.1` + NRI 时 ✅ | **`UNVERIFIED`**（待独立 K3s CI 验证） |
| **Linux 内核 `>= 5.12`** | `5.12+` / `6.x` | ✅ | 计划生成 (`overlayfs` + `procfs-hook`) | ✅ | 能力探测与计划 **`UNIT_PASS`**；静态 Go 容器实测 **`NATIVE_UNVERIFIED`** |
