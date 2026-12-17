# kmockgpu：统一多厂商异构 GPU/NPU 模拟框架架构设计方案

> **适用目标**：在无物理加速卡的 Kubernetes 集群（Kind / K3s / 普通 CPU 节点）上，统一模拟 **NVIDIA GPU、华为昇腾（Ascend NPU）、沐曦（MetaX GPU）、百度昆仑芯（KunlunXin XPU）** 等多厂商异构算力环境，端到端支撑 **K8s 调度与算力切分（HAMi / Volcano / DRA）、监控告警与拓扑发现、故障注入与自愈、以及各厂商原生插件与运维工具链** 的自动化测试与开发验证。

---

## 1. 背景分析与设计哲学

### 1.1 参考项目对比分析

目前业界已有两个极具代表性的开源项目，分别处于硬件模拟光谱的两端：

| 对比维度 | [NVIDIA Mokka (k8s-test-infra)](https://github.com/NVIDIA/k8s-test-infra) | [HAMi mock-device-plugin](https://github.com/Project-HAMi/mock-device-plugin) | **kmockgpu 设计定位** |
| :--- | :--- | :--- | :--- |
| **模拟层级** | **底层系统契约层（L2）**：模拟 PCI/sysfs、`/dev`、`/proc`、`lsmod`、Mock NVML/CUDA `.so`、NRI/CDI、`/dev/kmsg` | **K8s 资源接口层（L1）**：通过 kubelet Device Plugin gRPC 暴露虚拟扩展资源（如 `gpumem`/`gpucores`） | **L1 + L2 分层统一双模**：同一内核模型，按需按厂商启用 L1 轻量模拟或 L2 深度契约模拟 |
| **多厂商能力** | 仅支持 NVIDIA（核心状态结构、驱动与 ABI 深度耦合 NVIDIA） | 配置预留 11 厂商，实际仅实现 NVIDIA / 昇腾 / 海光（沐曦/昆仑芯未完成） | 原生面向异构多厂商设计，首批内置 **NVIDIA / 昇腾 / 沐曦 / 昆仑芯**，新厂商插件化接入 |
| **原生组件兼容** | 极高：原生 `nvidia-smi`、Device Plugin、DRA、GPU Operator、DCGM、NFD/GFD 零修改运行 | 不支持：`Allocate()` 为空实现，无法测试原生 Device Plugin、Exporter、CLI | L2 模式兼容各厂商原生插件/Exporter；L1 模式内置统一模拟插件与 Exporter 开箱即测 |
| **部署与运维体验** | 声明式 Profile + `nvml-mock-ctl` 运行时热覆写 + NRI 零侵入注入 | 无自动 Labeller，需手工 `kubectl patch status` + `kubectl annotate` | 声明式 Profile/CRD 全自动调和、零手工打标、`kmockctl` 统一运行时控制 |
| **故障注入能力** | 完整：掉卡、ECC、Xid、温控/功耗、NVLink 故障、`/dev/kmsg` 联动 | 无独立故障引擎 | 统一故障语义引擎，自动翻译为各厂商原生错误码、健康状态、事件流与内核日志 |

### 1.2 核心设计原则

1. **Simulation, not Emulation（模拟状态契约，不仿真计算通路）**
   借鉴 Mokka 的明确边界：模拟硬件对外暴露的**身份、拓扑、资源配额、遥测指标、健康/故障与运行时初始化契约**；不负责真实 CUDA/CANN/MACA/XPU 算子计算、显存数据搬运或性能压测。
2. **Single Source of Truth（单一事实来源 + 跨表面强一致）**
   节点上的硬件拓扑、卡数、显存、当前健康/故障、已分配状态由统一引擎维护。无论是 K8s `Node.Status`、HAMi Annotation、`lspci`、`*-smi`、管理库 `.so`、Exporter 指标还是 `/dev/kmsg`，均从同一状态派生，保证上层消费组件看到的视图严格一致。
3. **Layered Progressive Fidelity（分层渐进保真）**
   - **L1（云原生资源层）**：1 天内可接入任意新厂商，立即验证调度器、算力切分（HAMi/vGPU/Volcano/DRA）、监控告警与基础故障自愈；
   - **L2（底层系统契约层）**：将 Linux 硬件契约（PCI/sysfs、`/dev`、`/proc`、NRI/CDI、`libmockfs`）下沉为厂商无关底座，按厂商增量交付薄 C 管理库 `.so` 与契约包，让原生 Device Plugin / Exporter / Operator 无修改运行。
4. **Independent Layer Fault Attribution（分层独立故障归因）**
   借鉴 Mokka 架构原则：PCI 总线、内核驱动、管理库、Device Plugin、Exporter 各表面可独立开关或注入故障（例如“PCI 存在但驱动未就绪”、“管理库超时但设备仍在总线”），真实检验运维自愈系统的故障定界能力。
5. **Zero-Spec-Change Delivery（业务 Pod 零侵入交付）**
   业务测试 Pod 只需按生产环境习惯声明 `resources.limits` 或 `ResourceClaim`，无需修改 Pod Spec 挂载测试路径，由 NRI / CDI / 可选 Webhook 自动完成设备与 Mock 驱动注入。

---

## 2. 总体分层架构

```mermaid
flowchart TB
    subgraph CP ["控制面 (Control Plane & CLI)"]
        CRD["CRD / ConfigMap Profiles\n(MockAcceleratorProfile / MockFaultPolicy)"]
        CTL["kmockctl CLI\n(故障注入 / 遥测调节 / 状态观测)"]
        CAP["kmock-capture\n(真机采集 -> 脱敏 -> Profile 生成 & 校验)"]
    end

    subgraph AGENT ["节点统一代理 DaemonSet (kmockgpu-agent)"]
        direction TB
        SRC["StateSource & Enricher\n(Profile 监听 / PCI Domain 重映射 / NUMA 拓扑推导)"]
        ENGINE["Unified State & Fault Engine\n(Canonical Device Model + overrides.yaml + AllocWatch)"]
        UDS["Local State Server\n(UDS state.sock + 原子快照 state-snapshot.json)"]
        RECON["Reconcile Engine\n(PrepareStage -> Stage -> FinishStage -> Supervise -> Apply)"]
        SRC --> ENGINE
        ENGINE --> UDS
        ENGINE --> RECON
    end

    subgraph L1 ["Mode A: L1 云原生资源层模拟 (开箱即用 / 多厂商快接)"]
        DP["Unified Mock Device Plugin\n(多厂商整卡 & HAMi 切分资源)"]
        SYNC["Auto-Labeller & HAMi Syncer\n(Node Labels / Capacity / Register & Score Annotations)"]
        DRA["Mock DRA Driver\n(ResourceSlice / ResourceClaim)"]
        EXP["Unified Metrics Exporter\n(按厂商格式输出 Prometheus 指标)"]
    end

    subgraph L2BASE ["Mode B: L2 通用 Linux 硬件契约底座 (厂商无关)"]
        PCI["pcisysfs + sys-overlay\n(伪造 /sys/devices & /sys/bus/pci & NFD features.d)"]
        KMOD["kmod + procfshook + kmsg\n(/proc/modules / /sys/module / /proc/driver / /dev/kmsg)"]
        CDEV["chardev manager\n(按厂商主次设备号 mknod /dev/*)"]
        MOCKFS["通用 libmockfs.so\n(LD_PRELOAD 可配置路径重定向)"]
        DELIV["容器交付层\n(NRI Plugin + CDI Specs + K3s Webhook 兜底)"]
    end

    subgraph VENDORS ["厂商契约插件包 (Vendor Contract Packs)"]
        NV["NVIDIA Pack\n(libnvidia-ml / libcuda / nvidia-smi / Xid)"]
        ASC["昇腾 Ascend Pack\n(libdcmi / libascendcl / npu-smi / ErrorCode)"]
        MX["沐曦 MetaX Pack\n(libmxsml / libmcruntime / mx-smi / sGPU)"]
        KL["昆仑芯 KunlunXin Pack\n(libxpuml / libxpurt / xpu-smi / vXPU)"]
    end

    subgraph CONSUMERS ["目标测试对象 (无修改运行)"]
        SCHED["调度与虚拟化\n(K8s Scheduler / HAMi / Volcano / DRA)"]
        MON["监控与拓扑\n(DCGM / npu-exporter / metax-exporter / xpu-exporter / NFD)"]
        HEAL["故障检测与自愈\n(NVSentinel / MindCluster Fault / NPD / 自研自愈)"]
        WORKLOAD["业务容器 & 工具链\n(各厂商原生 DP / Operator / *-smi / SDK 初始化)"]
    end

    CRD --> SRC
    CTL --> ENGINE
    RECON --> L1
    RECON --> L2BASE
    VENDORS --> L1
    VENDORS --> L2BASE
    UDS --> VENDORS

    L1 --> SCHED
    L1 --> MON
    L2BASE --> MON
    L2BASE --> HEAL
    L2BASE --> WORKLOAD
    DELIV --> WORKLOAD
```

### 双模式协作策略

集群中**每个节点、甚至同一节点上的不同厂商卡**，都可以独立声明运行模式（`simulationMode: l1 | l2 | hybrid`）：

| 运行模式 | 启用组件 | 典型适用场景 |
| :--- | :--- | :--- |
| **`l1`（轻量 K8s 模拟）** | `Unified Device Plugin` + `Auto-Labeller/HAMi Syncer` + `Mock DRA` + `Unified Exporter` + 内置 `kmock-smi` 注入 | 快速搭建异构多厂商集群；验证调度策略、HAMi 算力切分、Volcano Gang Scheduling、监控大盘与告警规则、调度侧故障驱逐 |
| **`l2`（深度系统契约）** | 通用 Linux 硬件契约底座 + 厂商 Contract Pack（Thin C `.so` + `/dev` + `/sys` + `/proc` + NRI/CDI + `/dev/kmsg`） | 直接部署并测试**厂商原生 Device Plugin、原生 HAMi 插件、DCGM / npu-exporter / metax-exporter / xpu-exporter、NFD/GFD、Operator 与内核日志自愈系统** |
| **`hybrid`（渐进混合）** | 节点内 NVIDIA/昇腾跑 `l2`（对接原生组件），沐曦/昆仑芯先跑 `l1`（随开发进度无缝切换至 `l2`） | 工程落地期的平滑过渡，确保四大厂商从 Phase 1 起就全部可用 |

---

## 3. 四大厂商软硬件契约全景对比矩阵

在设计统一抽象之前，必须精确对齐四家厂商从 PCI 硬件层到云原生调度层的真实契约差异：

| 契约维度 | NVIDIA GPU | 华为昇腾 Ascend NPU | 沐曦 MetaX GPU | 百度昆仑芯 KunlunXin XPU |
| :--- | :--- | :--- | :--- | :--- |
| **典型测试型号** | A100-80G / H100 / L40S / B200 | Ascend 910B4 / 910B3 / 910C / 310P | MXC500 / MXC550 / MXN260 | KunlunXin P800 / R200 / R300 / K200 |
| **PCI Vendor ID** | `0x10de` | `0x19e5` | `0x9999` | `0x1d22` |
| **典型 PCI Device ID** | `0x20b2` (A100), `0x2330` (H100), `0x26b9` (L40S) | `0xd802` (910B), `0xd801` (910A), `0xd500` (310P) | `0x4001` / `0x4000` (C500), `0x4083` (变体) | `0x3684` (PF), `0x3685` (SR-IOV VF) |
| **PCI Class** | `0x030200` (3D) / `0x030000` (VGA) | `0x120000` (Processing accelerators) | `0x038000` (Display) / `0x030200` | `0x120000` (Processing accelerators) |
| **内核模块 (`lsmod`)** | `nvidia`, `nvidia_uvm`, `nvidia_modeset`, `nvidia_peermem` | `drv_davinci_intf_host`, `drv_devmng_host`, `drv_pcie_host`, `drv_seclib_host` | `metax` (及 DRM 依赖模块) | `xpu` / `kunlun` (XRE 驱动模块) |
| **字符设备 (`/dev/*`)** | `/dev/nvidia{0..N}` (195:N), `/dev/nvidiactl` (195:255), `/dev/nvidia-uvm` (510:0) | `/dev/davinci{0..N}`, `/dev/davinci_manager`, `/dev/devmm_svm`, `/dev/hisi_hdc` | `/dev/mxcd`, `/dev/mxnd`, `/dev/dri/renderD{128+N}`, `/dev/dri/card{N}` | `/dev/xpu{0..N}`, `/dev/xpuctrl` |
| **驱动/proc/sys 特征路径** | `/proc/driver/nvidia/{version,gpus/<bdf>/information}`, `/run/nvidia/driver` | `/usr/local/Ascend/driver/{version.info,lib64/}`, `/sys/bus/pci/devices/<bdf>` | `/opt/mxdriver/lib/`, `/opt/maca/lib/`, `/sys/class/drm/renderD*` | `/usr/local/xpu/`, `/opt/kunlun/`, `/sys/class/xpu/` |
| **核心管理库 (C ABI)** | `libnvidia-ml.so.1` (NVML) | `libdcmi.so` (+ `libdrvdsmi_host.so`) (DCMI) | `libmxsml.so` (MXSML) | `libxpuml.so` (XPUML) |
| **关键管理库初始化与查询 API** | `nvmlInit_v2`, `nvmlDeviceGetCount_v2`, `nvmlDeviceGetHandleByIndex_v2`, `nvmlDeviceGetMemoryInfo`, `nvmlDeviceGetUtilizationRates`, `nvmlEventSetWait` | `dcmi_init`, `dcmi_get_card_list`, `dcmi_get_device_id_in_card`, `dcmi_get_device_chip_info`, `dcmi_get_device_health`, `dcmi_get_device_errorcode_v2`, `dcmi_get_device_memory_info_v3`, `dcmi_subscribe_fault_event` | `mxSmlInit`, `mxSmlGetDeviceCount`, `mxSmlGetDeviceInfo`, `mxSmlGetMemoryInfo`, `mxSmlGetDeviceRealInfo`, `mxSmlGetChipUtilization` | `xpumlInit`, `xpumlDeviceGetCount`, `xpumlDeviceGetHandleByIndex`, `xpumlDeviceGetMemoryInfo`, `xpumlDeviceGetUtilization`, `xpumlDeviceGetHealth` |
| **运行时最小库** | `libcuda.so.1` / `libcudart.so.12` | `libascendcl.so` / `libruntime.so` | `libmcruntime.so` / `libmaca_runtime.so` | `libxpurt.so` / `libxpuapi.so` |
| **运维 CLI 工具** | `nvidia-smi` (`-L`, `-q`, `--query-gpu`, `topo -m`) | `npu-smi` (`info`, `info -l`, `info -m`, `info -t board/health/usages/memory/topo`) | `mx-smi` (`--show-memory`, `--show-hwinfo`, `--show-topo`, `--xml`) | `xpu-smi` / `xpu_smi` (`-m`, `-q`, `topo`) |
| **容器设备可见环境变量** | `NVIDIA_VISIBLE_DEVICES`, `CUDA_VISIBLE_DEVICES` | `ASCEND_VISIBLE_DEVICES`, `ASCEND_RT_VISIBLE_DEVICES` | `MACA_VISIBLE_DEVICES`, `METAX_VISIBLE_DEVICES` | `XPU_VISIBLE_DEVICES`, `BKCL_VISIBLE_DEVICES` |
| **K8s 原生资源名** | `nvidia.com/gpu` | `huawei.com/Ascend910`, `huawei.com/Ascend910B4`, `huawei.com/Ascend310P` | `metax-tech.com/gpu` | `kunlunxin.com/xpu` (或 `baidu.com/xpu`) |
| **HAMi 切分资源名** | `nvidia.com/gpumem` (MB), `nvidia.com/gpucores` (%), `nvidia.com/gpumem-percentage` | `huawei.com/<chip>-memory` (MB), `huawei.com/<chip>-core` (%, 仅 `hami-vnpu-core=true`) | `metax-tech.com/sgpu`, `metax-tech.com/vcore` (%), `metax-tech.com/vmemory` (**GiB**) | `kunlunxin.com/vxpu`, `kunlunxin.com/vxpu-memory` |
| **HAMi 节点注册 Annotation** | `hami.io/node-nvidia-register` (JSON), `hami.io/node-nvidia-score` | `hami.io/node-register-Ascend<chip>` (JSON), `hami-vnpu-core` | `metax-tech.com/node-gpu-devices`, `metax-tech.com/gpu.topology.{losses,scores}` | `hami.io/node-register-xpu` (JSON), `hami.io/node-handshake-xpu` |
| **NFD / GFD 典型节点标签** | `feature.node.kubernetes.io/pci-10de.present=true`, `nvidia.com/gpu.product` | `feature.node.kubernetes.io/pci-19e5.present=true`, `accelerator=huawei-Ascend910` | `feature.node.kubernetes.io/pci-9999.present=true`, `metax-tech.com/gpu.product`, `metax-tech.com/driver.ready` | `feature.node.kubernetes.io/pci-1d22.present=true`, `kunlunxin.com/xpu.product` |
| **原生监控 Exporter** | `dcgm-exporter` (基于 DCGM + NVML) | `npu-exporter` (MindCluster，基于 `libdcmi.so`) | `metax-exporter` / `mx-exporter` (基于 `libmxsml.so`) | `xpu-exporter` (基于 `libxpuml.so` / `xpu-smi`) |
| **卡间高速互联** | NVLink / NVSwitch / IB | HCCS / RoCE | MetaXLink / PCIe Switch | XPU-Link / PCIe |
| **故障信号与内核日志** | Xid Code (`NVRM: Xid (PCI:...): 79`) + ECC + NVML EventSet | Hex Fault Code (`0x80E01801` 等) + Health Level (0~3) + `dcmi_subscribe_fault_event` + `davinci` dmesg | MXSML Error/Health + ECC + `metax` dmesg | XPUML Health/Error + ECC + `xpu` dmesg |

> [!IMPORTANT]
> **四厂商关键差异与架构防坑要点**
> 1. **昇腾（Ascend）一卡多芯与切分互斥**：`dcmi_get_card_list` 返回 `card_id`，再经 `dcmi_get_device_id_in_card` 获取卡内芯片 `device_id`（910B 通常 1:1，310P/910C 可为 1:2）；且昇腾节点存在**硬切分模板（vir02/vir04/vir08/vir16）**与**软切分（`hami-vnpu-core=true`，此时 `huawei.com/<chip>-core` 固定按每卡 100 百分比上报，而非物理 AICore 数）**两种互斥模式。
> 2. **沐曦（MetaX）DRM 节点、单位与 QoS 策略**：沐曦依赖 Linux DRM 渲染节点 `/dev/dri/renderD*` + `/dev/mxcd`；HAMi sGPU 中 `metax-tech.com/vmemory` 单位为 **GiB**（而 NVIDIA/昇腾是 MB）；此外沐曦支持 **FixedShare / BestEffort / Exclusive** 三层 QoS 同卡隔离规则，且拓扑调度依赖 `metax-tech.com/gpu.topology.losses` 与 `scores` 注解。
> 3. **昆仑芯（KunlunXin）PF/VF 差异**：支持物理整卡（`0x3684`）、SR-IOV VF（`0x3685`）以及 HAMi vXPU 拓扑亲和调度（1/2/4/8 卡 NUMA 对齐）。
> 4. **HAMi 虚拟显存注册上限陷阱**：直接按 MB 注册 kubelet 扩展资源超过 ~120,000（>120GB）会导致 kubelet gRPC 消息过大或显示为 0，L1 模式必须原生支持 `memoryFactor` 缩放与 `hami-scheduler-device` ConfigMap 自动对齐。

---

## 4. 统一数据模型与声明式 API 设计

### 4.1 统一规范化硬件模型（Canonical Device Model）

为了同时容纳 NVIDIA（Card=GPU+MIG）、昇腾（Card→Chip→vNPU）、沐曦（GPU+DRM+sGPU QoS）和昆仑芯（XPU+PF/VF），核心状态模型采用 **Node → Card → Chip(Device) → Partition** 四级抽象 + 强类型 `vendorExtensions`：

```yaml
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: hetero-ai-node-demo
spec:
  simulationMode: l2              # l1 | l2 | hybrid
  nodeTopology:
    numaNodes:
      - id: 0
        cpuList: "0-31"
        memoryGiB: 256
      - id: 1
        cpuList: "32-63"
        memoryGiB: 256
    pciRootComplexes:
      - id: "pci0000:00"
        numaNode: 0
      - id: "pci0000:80"
        numaNode: 1

  # 支持同节点单厂商或异构多厂商声明
  acceleratorGroups:
    - vendor: ascend              # nvidia | ascend | metax | kunlun
      mode: l2                    # 可覆盖全局 simulationMode
      model: "Ascend910B4"
      driverVersion: "24.1.rc2"
      firmwareVersion: "7.3.0.1.231"
      count: 4
      cardLayout:
        chipsPerCard: 1
        pciVendorID: "0x19e5"
        pciDeviceID: "0xd802"
        pciClass: "0x120000"
        bdfTemplate: ["0000:01:00.0", "0000:02:00.0", "0000:81:00.0", "0000:82:00.0"]
        numaMapping: [0, 0, 1, 1]
      resources:
        memoryMiB: 32768
        computeUnits: 20          # 物理 AICore 数；NVIDIA 为 SM/100%
        powerLimitWatts: 350
      interconnect:
        type: HCCS                # NVLink | HCCS | MetaXLink | XPULink | PCIe
        topology: full-mesh       # full-mesh | ring | pair | custom-matrix
        bandwidthGBps: 200
      slicing:
        hamiEnabled: true
        mode: hami-vnpu-core      # exclusive | hami-soft | mig | vnpu-template | hami-vnpu-core | sgpu-qos
        splitCount: 4
        memoryFactor: 1
      telemetryDefaults:
        temperatureC: 42
        powerWatts: 85
        utilizationPct: 0
        memoryUsedMiB: 1024
        dynamicWave: true         # 启用合理范围内的时变遥测抖动
      extensions:
        ascend:
          commonWord: "Ascend910B4"
          aiCPU: 7
          vnpuTemplates:
            - { name: "vir05_1c_16g", aiCore: 5, aiCPU: 1, memoryMiB: 16384 }
            - { name: "vir10_3c_16g", aiCore: 10, aiCPU: 3, memoryMiB: 16384 }
```

> [!TIP]
> **内置开箱即用 Profile 库（`profiles/`）**
> 框架将预置主流机型的标准 Profile 模板，支持通过 `--set profile=ascend-910b4-8card` 一键部署，用户也可按需覆盖卡数与参数：
> - **NVIDIA**：`nvidia-a100-80g-8x`、`nvidia-h100-80g-8x`、`nvidia-l40s-48g-4x`
> - **昇腾**：`ascend-910b4-32g-8x`、`ascend-910b3-64g-8x`、`ascend-310p-24g-4x`
> - **沐曦**：`metax-c500-64g-8x`（含 sGPU 与 MetaXLink 拓扑）
> - **昆仑芯**：`kunlun-p800-96g-8x`、`kunlun-r200-32g-4x`

### 4.2 控制面 API 分层演进

- **Phase 1（低门槛配置驱动）**：直接通过 Helm Values + `ConfigMap` 下发 `MockNodeProfile` YAML（支持按 Node Label 选择不同 Profile 实现异构节点池），零 CRD 依赖即可在 Kind/K3s 快速启动。
- **Phase 2/3（声明式集群控制面 CRD）**：参考 Mokka Stage 1 控制面引入三个轻量 CRD：
  1. `MockAcceleratorProfile`（Cluster-scoped）：定义机型模板；
  2. `MockNodePool`（Cluster-scoped）：通过 `nodeSelector` 将不同 Profile 映射到不同节点组，实现集群级异构算力池编排；
  3. `MockFaultPolicy`（Namespaced / Cluster-scoped）：声明式编排混沌测试与故障注入策略（支持定时触发、按节点/设备标签选择、自动恢复 TTL）。

### 4.3 运行时热覆写模型（Runtime Overrides）

完全吸收 Mokka 的不可变基础配置 + 动态覆写分层设计，但将其泛化为跨厂商统一结构：

```text
Base MockNodeProfile (只读)
   < overrides.yaml [all]          (全节点设备覆写)
   < overrides.yaml [vendor:<v>]   (按厂商覆写)
   < overrides.yaml [device:<id>]  (按索引或 UUID 精准覆写)
   < AllocWatch Live State         (kubelet PodResources / HAMi 分配实时显存联动)
```

- 写入使用 `flock` 文件锁 + 原子 `rename` 落盘，防止读写撕裂；
- `kmockgpu-agent` 作为单一内存仲裁者实时合入新状态，并向 UDS 订阅方广播事件，同时刷新 `state-snapshot.json` 供离线/兜底读取。

---

## 5. 核心子系统详细设计

### 5.1 Node Agent 调和器与双模插件抽象

复用 Mokka 经实战检验的 **Barrier Reconcile 生命周期**（`Enrich` → `PrepareStage` → 并行 `Stage` 全量收集错误 → `FinishStage` → `Supervise/Reload Daemons` → 并行 `Apply`；退出时先 `Revoke` 再 `Discard`，且清理超时独立于 SIGTERM Context），并在其上定义清晰的 **双层插件接口**：

```go
// VendorAdapter 定义单个硬件厂商在 L1 与 L2 两层的完整适配契约
type VendorAdapter interface {
    Vendor() VendorID // "nvidia" | "ascend" | "metax" | "kunlun"

    // --- 统一规范化与校验 ---
    ValidateProfile(group *AcceleratorGroupSpec) error
    BuildDevices(node *NodeMeta, group *AcceleratorGroupSpec) ([]*CanonicalDevice, error)

    // --- 故障与遥测翻译 ---
    TranslateFault(dev *CanonicalDevice, fault *UnifiedFault) *VendorFaultView
    FormatKernelLog(dev *CanonicalDevice, fault *UnifiedFault) []string // 输出到 /dev/kmsg

    // --- Mode A: L1 云原生资源层契约 ---
    BuildL1Resources(devs []*CanonicalDevice, cfg *SlicingConfig) L1ResourceReport
    BuildNodeLabelsAndAnnotations(devs []*CanonicalDevice, cfg *SlicingConfig) (labels, annos map[string]string)
    BuildPrometheusMetrics(devs []*CanonicalDevice) []MetricSample

    // --- Mode B: L2 底层系统契约 ---
    KernelModules(group *AcceleratorGroupSpec) []kmod.Module
    CharDevices(devs []*CanonicalDevice) []chardev.Spec
    DriverFiles(devs []*CanonicalDevice) []DriverFileSpec // /proc/driver/*, version.info 等
    NFDFeatures(devs []*CanonicalDevice) map[string]string
    AllocationMatcher() nri.AllocationMatcher             // 识别该厂商设备分配证据
    CDISpecBuilder() cdi.SpecBuilder                      // 生成 /run/cdi/kmockgpu-<vendor>.yaml
    RenderCLI(cmd string, args []string, devs []*CanonicalDevice) (stdout string, exitCode int)
}
```

> [!NOTE]
> **新厂商接入极简路径**：接入海光 DCU / 摩尔线程 / 寒武纪等新厂商时，只需实现上述 `VendorAdapter` 接口（L1 阶段仅需实现基础方法与 L1 三个方法，约 200~300 行 Go 代码；L2 阶段再补充对应的 C ABI Shim 与驱动契约方法），核心引擎、`pcisysfs`、`kmod`、`NRI`、`kmockctl` 全部自动生效。

---

### 5.2 L2 厂商管理库 `.so` 架构选型（关键工程决策）

L2 模式下，真实厂商的 Device Plugin 和 Exporter（如 `ascend-device-plugin`、`npu-exporter`、`metax-exporter`、`xpu-device-plugin`）均会通过 CGo `dlopen()` 加载厂商管理库（`libnvidia-ml.so` / `libdcmi.so` / `libmxsml.so` / `libxpuml.so`）。

我们对比了两种 `.so` 实现方案：

| 对比维度 | 方案 A：Go `buildmode=c-shared`（Mokka 方式） | **方案 B：Thin C ABI Shim + UDS / Snapshot 双通路（推荐）** |
| :--- | :--- | :--- |
| **双 Go Runtime 冲突风险** | **高风险**：国产卡 Device Plugin 与 Exporter 几乎全是 **Go 编写**，Go 进程 `dlopen` Go `.so` 会导致进程内同时存在两套 Go Runtime（信号处理/线程栈/GC 存在版本敏感冲突） | **零风险**：`.so` 是纯 C 编译（无 Go Runtime），任何 Go / C++ / Python 进程 `dlopen` 100% 稳定 |
| **二进制体积（4 厂商合计）** | 4 × 15MB ≈ 60MB+（未含 Runtime 库） | 4 × ~150KB < 1MB，容器镜像极度轻量化 |
| **多厂商逻辑复用** | 每个 `.so` 独立打包一份状态解析/故障引擎 | **所有业务逻辑集中于单一 `kmockgpu-agent` Go 进程**，C Shim 仅做轻量序列化与结构体填充 |
| **实时故障事件回调** | 依赖轮询 `overrides.yaml`，难支持低延迟回调 | **原生支持 UDS 长连接推送**（直接驱动 NVML EventSet 与昇腾 `dcmi_subscribe_fault_event` 异步回调） |
| **容错与离线兜底** | 进程内读文件，不依赖 Agent 存活 | **双通路兜底**：优先走 UDS `state.sock`；若 Socket 不可达自动降级读取共享挂载的 `state-snapshot.json` |

#### 推荐的务实落地策略

1. **统一采用方案 B（Thin C ABI Shim + UDS/Snapshot）构建 `libkmock_client.a` 公共 C 通信底座 + 各厂商薄 C Shim**：
   - `shims/common/kmock_client.c`（~400 行纯 C）：封装 UDS 连接池、JSON/TLV 编解码、事件回调线程、以及 `state-snapshot.json` 降级解析；
   - `shims/vendors/{ascend,metax,kunlun,nvidia}/`：各厂商仅需实现约 25~40 个高频核心 C API，其余低频 API 由**头文件驱动的 Stub 代码生成器（`cmd/gen-c-stubs`）**自动生成导出符号并返回对应厂商的 `NOT_SUPPORTED` 错误码，确保真实组件 `dlopen` 绝不因缺符号崩溃；
   - 同步提供最小化 Runtime 初始化库（`libcuda.so` / `libascendcl.so` / `libmcruntime.so` / `libxpurt.so`），拦截 `Init` / `GetDeviceCount` / `SetDevice` / `Malloc`（CPU stub）调用，使业务容器健康探测与框架设备发现逻辑顺利通过。
2. **NVIDIA 阶段性工程加速选项**：
   - 由于开源社区已有高度成熟的 Mokka `libnvidia-ml.so`（已验证通过完整 `nvidia-smi` / DCGM / GPU Operator / DRA 套件），**Phase 1 对 NVIDIA L2 可直接支持桥接/复用 Mokka `libnvidia-ml.so`（同步导出兼容的 `config.yaml` + `overrides.yaml`）**，同时优先用方案 B 攻克昇腾 `libdcmi.so`、沐曦 `libmxsml.so`、昆仑芯 `libxpuml.so`；后续再决定是否将 NVIDIA 也切换至 Thin C Shim。

---

### 5.3 通用底层契约底座与零侵入容器交付

我们将 Mokka 中与 NVIDIA 解耦后的优秀底层能力抽离为完全厂商无关的公共底座：

1. **通用 PCIe / Sysfs 渲染器（`pkg/sysfs/pcisysfs`）**：
   - 支持任意 VendorID / DeviceID / SubsystemID / Class / Revision / Driver 绑定与 RootComplex-Switch-Endpoint 树形拓扑；
   - 继承 Mokka 的 **PCI Domain 冲突自动重映射 Enricher**（自动避开宿主机已占用的 `0000` 等 PCI Domain，确保 merged `/sys` 不隐藏真实宿主设备）；
   - 自动按厂商写入 NFD 本地特征文件 `/etc/kubernetes/node-feature-discovery/features.d/kmockgpu.features`（如 `pci-10de.present=true`、`pci-19e5.present=true`、`pci-9999.present=true`、`pci-1d22.present=true`）。
2. **通用内核模块与 `/proc` 模拟（`pkg/sysfs/kmod` + `procfshook`）**：
   - 合并宿主机真实 `/proc/modules` 与各活跃厂商声明的虚拟模块列表（如昇腾 `drv_davinci_intf_host`、沐曦 `metax`、昆仑芯 `xpu`），同步渲染 `/sys/module/<mod>/{coresize,refcnt,initstate,version,holders}` 与通用 `lsmod` 包装脚本；
   - 复用 Mokka 的安全静态 OCI `createContainer` Hook（`kmockgpu-procfs-hook`，基于 Linux 5.12 `openat2` + `open_tree`/`move_mount`）按配置挂载 `/proc/driver/<vendor>`，使 Go 编写的采集器直接读取 `/proc` 生效。
3. **可配置前缀的通用 `libmockfs.so`（`shims/libmockfs`）**：
   - 改造 Mokka 的 `libmockfs.c`，将硬编码的 `/proc/driver/nvidia*` 改为由环境变量 `KMOCKGPU_FS_PREFIXES`（默认覆盖 `/sys/bus/pci:/sys/devices/pci:/sys/module:/proc/modules:/proc/driver:/sys/class/drm:/sys/class/xpu`）驱动的通用 `LD_PRELOAD` 拦截库，一套 `.so` 服务所有厂商 C 工具（`lspci`、`lsmod` 等）。
4. **多厂商 NRI Plugin + CDI + 兜底注入（`pkg/inject/`）**：
   - **分配证据识别器（按厂商注册）**：
     - NVIDIA：`/dev/nvidiaN` + 精确 cgroup 规则 / CDI `k8s.device-plugin.nvidia.com/gpu=` / `k8s.gpu.nvidia.com/claim=` / `NVIDIA_VISIBLE_DEVICES`；
     - 昇腾：`/dev/davinciN` + 精确 cgroup 规则 / `ASCEND_VISIBLE_DEVICES` / CDI `huawei.com/npu=`；
     - 沐曦：`/dev/mxcd` + `/dev/dri/renderD*` 精确 cgroup / `MACA_VISIBLE_DEVICES` / CDI `metax-tech.com/gpu=`；
     - 昆仑芯：`/dev/xpuN` + 精确 cgroup 规则 / `XPU_VISIBLE_DEVICES` / CDI `kunlunxin.com/xpu=`；
   - **严格可见性隔离（MEP-0002 不变量）**：NRI 解析容器实际获得的卡索引/UUID/HAMi 切分配额后，向容器注入 `KMOCKGPU_VISIBLE_DEVICES=<allocated_ids>` 及受限视图标识，容器内的 `*-smi` 和管理库只能看到**分配给自己的卡与切分后的显存/算力额度**；
   - **集群运行时兼容矩阵**：
     - Kind / 标准 containerd >= 1.7：**默认走 NRI + CDI**（零 Pod Spec 修改、零 kubelet 侵入）；
     - K3s / 未启用 NRI 的 containerd：L1 模式下直接通过 Device Plugin `Allocate()` 返回 Env + Bind Mounts；L2 模式下可选启用轻量 **Mutating Admission Webhook** 自动补齐 VolumeMount 与 Env，确保无卡 K3s 集群同样开箱即用。

---

### 5.4 双轨 `*-smi` CLI 模拟方案

鉴于国产卡真实 `npu-smi` / `mx-smi` / `xpu-smi` 二进制通常受驱动包授权限制，且部分版本 CLI 会绕过用户态 `.so` 直接对 `/dev/*` 发起私有 `ioctl`：

1. **轨道一（默认内置）：统一多厂商 `kmock-smi` 单二进制**
   - 在容器 `/opt/kmockgpu/bin/` 下将 `kmock-smi` 创建软链接为 `nvidia-smi`、`npu-smi`、`mx-smi`、`xpu-smi`、`xpu_smi`（按节点活跃厂商创建）；
   - 通过 `os.Args[0]` 自动路由到对应 `VendorAdapter.RenderCLI()`，通过 UDS/快照读取实时状态（含当前故障、温度、显存分配、容器内可见设备过滤），严格输出与真实工具一致的 CLI 表格、JSON/XML、CSV 与退出码：
     - `nvidia-smi`：标准总览表、`-L`、`--query-gpu=... --format=csv,noheader,nounits`、`-q`、`topo -m`；
     - `npu-smi`：`info`、`info -l`、`info -m`、`info -t board/health/usages/memory/temp/power/topo -i <id> -c <chip>`；
     - `mx-smi`：默认总览表、`--show-memory`、`--show-hwinfo`、`--show-topo`、`--show-version`、`--xml`；
     - `xpu-smi` / `xpu_smi`：默认总览表、`-m`、`-q`、`topo`。
2. **轨道二（可选高保真 BYOB）**：
   - 用户可在内网 CI 中通过 `byobBinaries` 挂载真实厂商驱动镜像中的 `nvidia-smi` / `npu-smi` / `mx-smi` / `xpu-smi` 二进制（适用于通过公开管理库 `.so` 工作的版本），由我们的 L2 Thin C `.so` 承接其动态库调用。

---

### 5.5 统一故障注入引擎与跨表面一致性

#### 统一故障分类与四厂商映射矩阵

| 统一故障类型 (`UnifiedFaultType`) | NVIDIA 原生映射 | 昇腾 Ascend 原生映射 | 沐曦 MetaX 原生映射 | 昆仑芯 KunlunXin 原生映射 |
| :--- | :--- | :--- | :--- | :--- |
| **`device_lost`**（掉卡/PCIe 断连） | NVML `GPU_IS_LOST` + Xid `79` + `NVRM: Xid` kmsg | DCMI Health=`CRITICAL(3)` + ErrorCode `0x80E01801` + 事件推送 + `davinci` kmsg | MXSML `GPU_IS_LOST` + Health=`Error` + `metax` kmsg | XPUML `DEVICE_LOST` + Health=`Unhealthy` + `xpu` kmsg |
| **`ecc_uncorrectable`**（不可纠正 ECC/HBM 错） | NVML Double-Bit ECC 计数增长 + Xid `48`/`63`/`94` + Page Retirement | DCMI HBM/DDR 多比特 ECC 错误码（如 `0x80C98008`）+ Health=`MAJOR/CRITICAL` | MXSML Uncorrectable ECC 计数递增 + 健康降级 | XPUML HBM Uncorrectable ECC 计数递增 + 健康降级 |
| **`interconnect_error`**（卡间互联故障） | NVLink CRC/Replay/Recovery 错 + Link Down + Xid `74` | HCCS 链路错/降速/断连错误码 + `npu-smi` Link Status=`DOWN` | MetaXLink 链路错 + 拓扑矩阵降级（丢弃直连权重） | XPU-Link 链路错 + 拓扑亲和降级 |
| **`thermal_throttle`**（过温/功耗降频） | 温度超限 + `SwThermalSlowdown` Throttle Reason + 降频 | 芯片过温告警码 + Health=`MINOR/MAJOR` + 降频 | 温度/功耗超阈值告警 + 时钟频率下降 | 温度超阈值告警 + 时钟频率下降 |
| **`driver_error`**（驱动不可用/独立层故障） | 关闭 `/proc/driver/nvidia` 或 `nvmlInit` 返回 `DRIVER_NOT_LOADED`（PCI 仍保留） | `dcmi_init` 返回错误 / 隐藏 `/dev/davinci_manager`（PCI 仍保留） | `mxSmlInit` 返回错误 / 隐藏 `/dev/mxcd`（PCI 仍保留） | `xpumlInit` 返回错误 / 隐藏 `/dev/xpuctrl`（PCI 仍保留） |
| **`native`**（厂商原生错误码透传） | 任意 Xid（如 `--code 31,48,79,95`） | 任意 32/64 位 Hex 故障码（匹配 MindCluster 故障等级） | 任意 MXSML 错误码 | 任意 XPUML 错误码 |

#### 跨表面故障传播时序

```mermaid
sequenceDiagram
    participant Test as 自动化测试 / kmockctl
    participant Agent as kmockgpu-agent (Fault Engine)
    participant Kmsg as /dev/kmsg (kernellog)
    participant UDS as UDS state.sock & Snapshot
    participant DP as 原生或 L1 Device Plugin
    participant Exp as 原生或 L1 Exporter
    participant Heal as 监控告警 & 故障自愈系统

    Test->>Agent: fault inject --node n1 --vendor ascend --device 0 --type device_lost
    Agent->>Agent: 校验并原子更新 overrides.yaml & 内存状态
    par 并行广播至所有契约表面
        Agent->>Kmsg: 写入厂商格式内核日志 (dmesg / journald _TRANSPORT=kernel)
        Agent->>UDS: 推送异步故障事件 + 刷新 state-snapshot.json
    end
    UDS-->>DP: DCMI/NVML/MXSML/XPUML 返回 Unhealthy 或触发事件回调
    DP->>Heal: K8s ListAndWatch 上报设备 Unhealthy，扣减 Node Allocatable
    UDS-->>Exp: Exporter 采集故障码与健康指标暴露至 Prometheus
    Kmsg-->>Heal: NPD / 日志自愈探针捕获内核错误日志
    Heal->>Heal: 触发告警、节点 Cordon / 故障卡隔离 / 任务重调度
```

---

### 5.6 调度、切分与监控全链路支撑

1. **整卡调度与拓扑感知（K8s Default / Volcano / DRA）**：
   - L1/L2 均提供真实的 `Node.Status.Capacity/Allocatable`、`TopologyInfo.Nodes`（NUMA 节点对齐，确保 Topology Manager 生效）与 PCIe/NUMA sysfs 拓扑；
   - L1 内置轻量 DRA Driver，支持基于 `ResourceSlice`（携带模型、显存、PCIe Root、互联域属性）的 `ResourceClaim` 测试；L2 支持直接部署厂商 DRA Driver。
2. **HAMi 多厂商算力切分**：
   - 彻底解决 `mock-device-plugin` 需要手工 `kubectl patch`/`annotate` 的痛点：`kmockgpu-agent` 根据 `MockNodeProfile` **全自动维护** `Node.Status`（通过标准 kubelet Device Plugin 协议，不再暴力 patch status）、`hami.io/node-*-register`、昇腾 `hami-vnpu-core`、沐曦 `metax-tech.com/node-gpu-devices` 及 `gpu.topology.{losses,scores}` 注解；
   - `AllocWatch` 组件同时监听 kubelet `PodResources` Socket 与 Pod 上的 HAMi 分配注解（如 `hami.io/vgpu-devices-allocated`），自动将真实已分配显存/切片反馈回 `State Engine`，使 `*-smi` 和 Exporter 实时呈现显存占用变化。
3. **监控可观测性（四厂商 Exporter）**：
   - **L2 模式**：直接部署真实 `dcgm-exporter`、`npu-exporter`、`metax-exporter`、`xpu-exporter`，通过挂载/NRI 注入接入 Mock `.so` 与设备节点，验证真实采集器、指标名、标签与告警规则；
   - **L1 模式**：内置 `Unified Metrics Exporter`，按厂商标准指标模板（如 `DCGM_FI_DEV_GPU_TEMP`、`npu_chip_info_hbm_used_memory`、`mx_gpu_memory_used`、`xpu_memory_used`）暴露 Prometheus `/metrics`，低开销支持监控大盘与告警链路测试。

---

### 5.7 证据驱动的保真度保障：`kmock-capture`

借鉴 Mokka 的 `mokka-capture` 最佳实践，设计厂商无关的真机采集与保真回归工作流：

1. **`collect`**：在真实有卡机器（NVIDIA / 昇腾 / 沐曦 / 昆仑芯）上执行一次性只读采集，收集 `lspci -vvnn`、`/sys/bus/pci` 拓扑、`lsmod`、`/dev` 列表、`*-smi` 输出、管理库关键字段与 Exporter 指标样本；
2. **`scrub`**：关系保持脱敏（保留 PCI/NUMA/互联拓扑关联，匿名化序列号、UUID、主机名、IP/MAC）；
3. **`generate`**：自动生成高精度 `MockNodeProfile` YAML；
4. **`diff`**：在 CI 中将 `kmockgpu` 模拟节点的输出与脱敏后的真机 Golden Capture 做结构化比对，防止升级回归。

---

## 6. 仓库目录结构规划

```text
kmockgpu/
├── api/
│   └── v1alpha1/                  # Unified Profile / Overrides / FaultPolicy / CRD Schema
├── cmd/
│   ├── kmockgpu-agent/            # 节点 DaemonSet 主进程 (Reconciler + State Engine + L1 + UDS)
│   ├── kmockgpu-nri/              # 容器运行时 NRI 注入 Sidecar
│   ├── kmockgpu-procfs-hook/      # 静态安全 OCI Hook (/proc/driver 注入)
│   ├── kmockctl/                  # 运行时控制与故障注入 CLI
│   ├── kmock-smi/                 # 多厂商统一模拟 CLI (argv[0] -> nvidia/npu/mx/xpu-smi)
│   ├── gen-c-stubs/               # 基于厂商 .h 头文件的 C ABI Stub 自动生成器
│   └── kmock-capture/             # 真机采集、脱敏与保真度 Diff 工具 (Phase 3)
├── pkg/
│   ├── model/                     # Canonical Device / Topology / Slicing / Fault 统一模型
│   ├── state/                     # State Engine, overrides.yaml 合并, UDS Server, Snapshot, AllocWatch
│   ├── agent/                     # 通用 Reconciler (Enrich/Stage/Supervise/Apply/Revoke/Discard)
│   ├── l1/                        # Mode A: Unified Device Plugin, HAMi Syncer, Mock DRA, Unified Exporter
│   ├── sysfs/                     # Mode B 通用底座: pcisysfs, kmod, chardev, sysoverlay, nfd, numa, kmsg
│   ├── inject/                    # NRI 纯决策引擎, CDI Spec 生成器, 可选 Mutating Webhook
│   └── vendors/                   # 厂商插件注册中心与各厂商实现
│       ├── registry.go            # VendorAdapter 接口与注册机制
│       ├── nvidia/                # NVIDIA Adapter (L1 + L2 + Xid + CLI + Mokka 桥接)
│       ├── ascend/                # 昇腾 Adapter (L1 + L2 + DCMI 协议映射 + 硬/软切分 + CLI)
│       ├── metax/                 # 沐曦 Adapter (L1 + L2 + MXSML 映射 + sGPU QoS/拓扑 + CLI)
│       └── kunlun/                # 昆仑芯 Adapter (L1 + L2 + XPUML 映射 + vXPU/SR-IOV + CLI)
├── shims/                         # 纯 C 动态库 (独立 Makefile + Docker 跨平台构建)
│   ├── common/                    # libkmock_client (UDS RPC + Snapshot 降级公共 C 静态库)
│   ├── libmockfs/                 # 通用可配置前缀 LD_PRELOAD 文件路径拦截库
│   ├── ascend/                    # libdcmi.so + libdrvdsmi_host.so + libascendcl.so
│   ├── metax/                     # libmxsml.so + libmcruntime.so
│   ├── kunlun/                    # libxpuml.so + libxpurt.so
│   └── nvidia/                    # 薄 C libnvidia-ml.so / 或 Mokka 桥接构建脚本
├── profiles/                      # 预置主流卡型 Profile 库 (nvidia / ascend / metax / kunlun)
├── deploy/
│   ├── helm/kmockgpu/             # 统一 Helm Chart (DaemonSet + NRI + RBAC + Profiles + Webhook)
│   └── manifests/                 # Kind / K3s 快速验证清单
├── docs/
│   └── architecture.md            # 本文档
└── tests/
    ├── unit/                      # 模型、合并、故障翻译、NRI 决策单元测试
    ├── abi/                       # CGo/dlopen 测试各厂商 .so ABI 与符号完整性
    └── e2e/                       # Kind 集群全链路测试 (调度/HAMi/Exporter/故障注入自愈)
```

---

## 7. 分阶段实施路线图与验收里程碑

### Phase 1：统一内核 + L1 四厂商全通 + NVIDIA/昇腾 L2 标杆（建议周期：3~4 周）

| 交付模块 | 核心工作内容 | 验收标准 |
| :--- | :--- | :--- |
| **统一引擎与 Agent** | 完成 `CanonicalDeviceModel`、`overrides.yaml`、`State/Fault Engine`、UDS + Snapshot 服务、`kmockctl`、Barrier Reconciler | `kmockctl` 热改温度/显存/注入故障，<1s 跨视图生效 |
| **L1 全四厂商打通** | 完成 `Unified Device Plugin`、`Auto-Labeller & HAMi Syncer`、`Unified Exporter` 及 **NVIDIA / 昇腾 / 沐曦 / 昆仑芯** 四个 L1 Adapter | Kind 集群一键拉起 4 节点异构算力池；原生调度与 HAMi 切分（含昇腾软/硬切、沐曦 sGPU、昆仑芯 vXPU）零手工打标全通；Prometheus 采集四厂商指标 |
| **L2 通用底座 + 双标杆** | 落地 `pcisysfs`、`kmod`、`chardev`、`libmockfs.so`、NRI/CDI 注入、`kmock-smi`（4 厂商 CLI）；**昇腾落地 `libdcmi.so` Thin C Shim**；**NVIDIA 桥接 Mokka `libnvidia-ml.so`** | 无卡 Kind 节点上直接运行真实 `nvidia-device-plugin`、`dcgm-exporter`、真实 `ascend-device-plugin`、`npu-exporter` 与 `nvidia-smi`/`npu-smi`；注入 `device_lost` 触发 `/dev/kmsg` + Device Plugin 隔离 + Exporter 告警 |

### Phase 2：沐曦 & 昆仑芯 L2 深度契约 + 完整故障自愈验证（建议周期：3~4 周）

| 交付模块 | 核心工作内容 | 验收标准 |
| :--- | :--- | :--- |
| **沐曦 L2 Contract Pack** | 落地 `libmxsml.so`、`libmcruntime.so`、`/dev/mxcd` + `/dev/dri/renderD*`、`metax` sysfs/kmod、MetaXLink 拓扑矩阵 | 无卡节点直接运行真实 `metax-gpu-device`、`metax-exporter` 与 `mx-smi`，sGPU 切分与拓扑调度通过 |
| **昆仑芯 L2 Contract Pack** | 落地 `libxpuml.so`、`libxpurt.so`、`/dev/xpu*` + `/dev/xpuctrl`、`xpu` sysfs/kmod、PF/VF 模拟 | 无卡节点直接运行真实 `xpu-device-plugin`、`xpu-exporter` 与 `xpu-smi`，vXPU 与 NUMA 亲和调度通过 |
| **故障自愈与 `AllocWatch`** | 补齐 6 类统一故障（含分层独立故障：PCI-only/Driver-fail/Link-down）+ `AllocWatch`（Kubelet + HAMi 显存实时联动）+ K3s Webhook 兜底 | 完整跑通“故障注入 -> 监控告警 -> 节点/卡隔离 -> Pod 重调度 -> 故障恢复上线”自动化 E2E 闭环 |

### Phase 3：企业级控制面、DRA 与真机证据闭环（建议周期：按需演进）

- 落地集群级 CRD 控制器（`MockAcceleratorProfile` / `MockNodePool` / `MockFaultPolicy`）实现声明式混沌编排；
- 完善 K8s DRA（`ResourceSlice` / `ResourceClaim`）多厂商支持；
- 落地 `kmock-capture` 工具链，基于生产真实国产卡采集校验各厂商 Profile 与 `.so` 保真度；
- 如后续有大规模百/千节点异构调度压测需求，平滑接入 KWOK Sharded DataPlane（复用 Mokka `mokka-kwok` 分片缓存架构）。

---

## 8. 评审确认清单（进入 MVP 编码前请确认）

在启动 Phase 1 MVP 编码前，需要重点确认以下 4 个关键架构拍板点：

1. **L2 厂商管理库实现路线**：是否采用 **Thin C ABI Shim + UDS / Snapshot 双通路** 作为统一标准（规避 Go 进程 `dlopen` Go `.so` 双 Runtime 冲突），且在 Phase 1 对 NVIDIA 先桥接复用 Mokka 现成的 `libnvidia-ml.so`，优先手写昇腾 `libdcmi.so` 作为国产卡 L2 标杆？
2. **代码仓库组织方式**：以当前仓库根目录作为主项目 Go Module（将本地参考仓库纳入 `.gitignore`）？
3. **国产卡头文件与原生组件镜像来源**：团队是否持有昇腾（`dcmi_interface_api.h`）、沐曦（`mxsml.h`）、昆仑芯（`xpuml.h`）的真实 SDK 头文件及原生 Device Plugin / Exporter 镜像用于 ABI 对齐与集成验证？
4. **Phase 1 优先验证的目标消费栈**：优先跑通 `Kind + HAMi + 四厂商 L1` 闭环，还是 `Kind + 真实 NVIDIA/昇腾原生组件` L2 深度闭环，或按 Phase 1 计划同步推进？
