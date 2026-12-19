# kmockgpu：统一多厂商异构 GPU/NPU 模拟框架架构设计方案（v2.1）

> **文档状态**：Architecture Design v2.1（已完成 Phase 0 全部 10 项退出门禁 `P0-T01 ~ P0-T10` 原型验证，见 [Phase 0 报告](phase0-report.md)；目标集群依赖已按最新稳定版锁定为 **Kubernetes `v1.38.0` / Kind `v0.33.0` (`v1.37.0`) / K3s `v1.37.4+k3s1` / containerd `v2.4.3` / HAMi `v2.11.1` / Mokka `12eb12e`**，详见 [version-matrix.yaml](vendors/version-matrix.yaml)）
>
> **目标范围**：在无物理加速卡的 Kubernetes 集群（Kind / 标准 containerd CPU 节点，以及经能力探测确认边界的 K3s 节点）上，统一模拟 **NVIDIA GPU、华为昇腾（Ascend NPU）、沐曦（MetaX GPU）、百度昆仑芯（KunlunXin XPU）** 等多厂商异构算力环境，支撑 **K8s 调度与算力切分（HAMi / Volcano / DRA）、监控告警与拓扑发现、故障注入与自愈链路验证，以及指定版本矩阵内的厂商原生组件与 CLI 工具测试**。

---

## 1. 背景分析与设计原则

### 1.1 参考项目真实能力边界核验

当前业界两个代表性参考项目分别处于硬件模拟光谱的两端，源码核验明确了其能力边界与复用前提：

| 对比维度 | [NVIDIA Mokka (k8s-test-infra)](https://github.com/NVIDIA/k8s-test-infra) (`12eb12e`) | [HAMi mock-device-plugin](https://github.com/Project-HAMi/mock-device-plugin) (`8be1424`) | **kmockgpu v2.1 设计定位** |
| :--- | :--- | :--- | :--- |
| **模拟层级** | **底层系统契约层（L2）**：模拟 PCI/sysfs、`/dev`、`/proc`、`lsmod`、Mock NVML/CUDA `.so`、NRI/CDI、可选 `/dev/kmsg` | **K8s 虚拟数量层（L1 局部）**：按 Node Annotation 聚合注册虚拟扩展资源，不注册整卡资源 | **L1 + L2 分层统一架构**：以版本化状态与分配账本为核心，通过资源级所有权计划按需组合 L1 与 L2 |
| **多厂商真实状态** | 仅支持 NVIDIA（核心状态、驱动与 ABI 耦合 NVIDIA） | 实际仅初始化 NVIDIA / 昇腾 / 海光；沐曦仅有配置结构，昆仑芯 `RunManager` 存在死循环阻塞 bug 且未 wired | 原生多厂商可插拔架构，首批覆盖 **NVIDIA / 昇腾 / 沐曦 / 昆仑芯**，按证据等级与能力矩阵渐进交付 |
| **分配与隔离真实性** | `AllocWatch` 仅识别 `nvidia.com/gpu` 并按默认 50% 生成合成显存；`detectVisibleDevicesAt()` 在无 `/dev/nvidiaN` 时返回 `nil`（不裁剪）；配置缺失默认回退 **8 张 GPU**；NRI/CDI 默认挂载可写配置目录（支持 `nvidia-smi -r`） | `ListAndWatch` 每 10 秒上报全部 `Healthy` 的逻辑 ID（`mock-devices-id-%d`）；`Allocate()` 返回空响应；健康检查仅看 `Node.Status.Capacity` 且未过滤单卡 `Health=false` | 将 **Allocation Ledger + AllocationSet** 作为权威分配源，严格分离物理容量、健康容量、分配额度与遥测使用量，并强制按授权视图隔离 |
| **原生组件兼容性** | 经过特定版本 E2E 验证（GPU Operator / DCGM / Device Plugin / DRA / HAMi `2.11.0`，依赖明确部署参数与运行时配置） | 无法运行原生 Device Plugin / Exporter / CLI | 支持**指定版本、指定部署参数与指定运行时条件**下的原生组件集成测试，兼容范围由自动化测试矩阵持续验证 |
| **故障注入与可信度** | 支持掉卡、ECC、Xid、温控/功耗、NVLink 故障；`/dev/kmsg` 默认关闭 | 无故障引擎；`MockLister` 不支持运行期动态增删资源类型 | 统一故障对象（含作用域、生命周期、事件序号日志与投影矩阵）；宿主机 `/dev/kmsg` 默认关闭 |

> [!NOTE]
> **对参考仓库的复用边界**
> - **HAMi `mock-device-plugin`**：仅参考其资源命名、部分 Annotation 编码格式、聚合公式与测试样本；其运行框架（固定 10s/30s 轮询、`MockLister` 无法动态增删资源、空 `Allocate()`、只读 `Capacity` 健康检查）**不作为** kmockgpu L1 的运行基础。
> - **NVIDIA Mokka**：借鉴其 Barrier Reconcile 生命周期、可选接口组合模式、`pcisysfs`/`kmod`/`procfshook`/`sysoverlay` 渲染模式、`flock` 锁文件原子发布以及 `mokka-capture` 取证工作流；Phase 1 集成固定版本 Mokka 时必须通过 Phase 0 隔离门禁（`P0-T04 ~ P0-T06`，见 §5.3.2）。

### 1.2 核心设计原则

1. **Simulation, not Emulation（模拟契约状态，不仿真算子执行）**
   模拟硬件对外暴露的身份、拓扑、分配权属、遥测、健康/故障及基础初始化契约；不模拟 CUDA/CANN/MACA/XPU 计算内核、真实显存数据搬运或性能压测。
2. **Trustworthy Accounting & Isolation First（分配可信、隔离可信、协议可信优先）**
   架构设计优先保证三个核心问题经得起端到端验收：**谁分配了哪张卡/切片（分配可信）、容器在异常/重启/配置变更下实际可见什么（隔离可信）、与锁定版本的真实 K8s/HAMi/厂商契约是否严格对齐（协议可信）**。
3. **Explicit Ownership & Fail-Closed Validation（资源级所有权 + 失败关闭）**
   按 `resourceName`、Annotation 协议角色、设备池与共享内核表面明确所有权与协调边界；检测到配置冲突、消息预算超限或隔离退化时主动拒绝发布，绝不静默扩大设备授权或归零资源。
4. **Layered Versioned Consistency（分层版本化一致）**
   所有外部表面从带版本号（`Revision`）的不可变状态快照投影生成，独立记录 `desiredRevision` / `observedRevision` 与收敛 SLA；同时原生支持分层独立故障归因。
5. **Evidence-Driven Vendor Contracts（证据驱动的厂商契约）**
   所有厂商 PCI ID、设备节点、C ABI 符号、错误码、Annotation 与 Exporter 指标均标注证据等级（A/B/C/D）并建立版本化证据索引，国产卡 L2 契约以 Phase 0 实测取证作为开发前置门禁。

---

## 2. 总体分层架构与核心子系统

### 2.1 五大解耦核心子系统

```mermaid
flowchart TB
    subgraph INPUT ["声明式输入与控制"]
        PROF["Profile / ConfigMap / CRD\n(硬件声明 + 资源所有权计划 + HAMi 版本)"]
        FPOL["Fault Policy / kmockctl\n(故障策略 / 运行时控制 / doctor / explain / diff)"]
        CAP["kmock-capture\n(真机采集 -> 脱敏 -> Profile 生成 -> Diff 回归)"]
    end

    subgraph CORE ["kmockgpu-agent 核心引擎 (单一版本化状态机)"]
        INV["1. Canonical Hardware Inventory\n(DeviceIdentity / ResourceUnit / Endpoint + 内核编号协调)"]
        LEDGER["2. Allocation Ledger & AllocationSet\n(Observation -> 身份解析 -> 持久化账本 -> 容器授权集)"]
        FAULT["3. Fault Engine\n(故障作用域 / 生命周期 / FaultEvent 序号日志 / 投影规则)"]
        VSTATE["4. Versioned Device State\n(不可变快照 View + Revision + AgentEpoch + Surface Board)"]
        INV --> VSTATE
        LEDGER --> VSTATE
        FAULT --> VSTATE
    end

    subgraph PLANES ["5. 三大外部投影平面 (受 OwnershipPlan 严格约束)"]
        subgraph L1P ["L1 Resource Plane (K8s 资源与调度平面)"]
            DP["Lifecycle-Aware Device Plugin\n(事件驱动 ListAndWatch + 动态增删 + proto.Size 预算)"]
            ALLOCP["AllocationProvider & HAMiCodec\n(主/从资源分配事务 + WAL 恢复 + 版本化协议编解码)"]
            DRA["DRA Driver (Phase 3)\n(ResourceSlice + NodePrepare/Unprepare)"]
        end

        subgraph L2P ["L2 Hardware Plane (底层系统契约平面)"]
            SYS["Node-Level Surface Renderer\n(节点级规划并统一合并 pcisysfs / kmod / /dev/dri / NFD / CDI)"]
            UDS["Scoped Local State Server\n(admin/ | management/ | allocations/set-uid/ 目录隔离)"]
            SHIM["Thin C ABI Shims + 通用 libmockfs.so\n(libdcmi / libmxsml / libxpuml / 受控 Mokka 桥接)"]
            DELIV["Container Delivery\n(容器级投影: NRI / CDI / 能力探测降级)"]
        end

        subgraph TELP ["Telemetry & CLI Plane (遥测与工具平面)"]
            EXP["Unified L1 Exporter\n(锁定目标版本指标表)"]
            CLI["双轨 *-smi CLI\n(内置 kmock-smi + 适用范围内的 BYOB)"]
            KLOG["Fault Log Sink\n(disabled | simulated | host)"]
        end
    end

    PROF --> INV
    FPOL --> FAULT
    FPOL --> VSTATE
    VSTATE --> L1P
    VSTATE --> L2P
    VSTATE --> TELP
```

### 2.2 资源级所有权计划（Resource-Level OwnershipPlan）

为解决同厂商内不同扩展资源由不同插件发布（如整卡计数资源与虚拟显存/算力资源分属不同组件）以及 HAMi 握手/节点锁由多方按协议阶段协同的真实需求，将粗粒度组级配置展开为 **资源级 `OwnershipPlan`**：

```yaml
acceleratorGroups:
  - name: nvidia-l2-pool
    vendor: nvidia
    fidelity: l2
    ownershipPlan:
      resources:
        - resourceName: "nvidia.com/gpu"
          publisher: external          # kmockgpu | external | disabled
          allocationEngine: device-plugin # device-plugin | dra | none
      annotations:
        - key: "hami.io/node-nvidia-register"
          role: external-publisher     # single-publisher | protocol-coordinator | read-only-observer | external-publisher
        - key: "hami.io/node-handshake"
          role: protocol-coordinator   # 明确允许调度器与插件按协议阶段协同写入
      metricsPublisher: external       # kmockgpu | external | disabled
      hardwareSurfaces: kmockgpu       # kmockgpu | disabled

  - name: ascend-l1-pool
    vendor: ascend
    fidelity: l1
    ownershipPlan:
      resources:
        - resourceName: "huawei.com/Ascend910B4"
          publisher: kmockgpu
          allocationEngine: device-plugin
        - resourceName: "huawei.com/Ascend910B4-memory"
          publisher: kmockgpu
          allocationEngine: device-plugin
        - resourceName: "huawei.com/Ascend910B4-core"
          publisher: kmockgpu
          allocationEngine: device-plugin
      annotations:
        - key: "hami.io/node-register-Ascend910B4"
          role: single-publisher
        - key: "hami.io/node-handshake-Ascend910B4"
          role: protocol-coordinator
        - key: "hami.io/mutex.lock"
          role: protocol-coordinator
      metricsPublisher: kmockgpu
      hardwareSurfaces: disabled
```

#### 节点级硬不变量与冲突检测边界（R-P0-04）

1. **资源名单一发布者**：同一节点、同一 `resourceName` 在 `OwnershipPlan` 内只能有一个 `publisher`。
   - **冲突检测能力边界**：Kubernetes Device Plugin 注册协议中 `endpoint`（Socket 文件名）与 `resource_name` 相互独立，外部未知进程可通过不同 Socket 抢注相同资源名。因此启动前校验覆盖：kmockgpu 自身配置查重、已知外部插件 DaemonSet/Socket 检查，以及通过 kubelet `Node.Status.Capacity`/`PodResources` 观测到的非预期资源发布者；E02 的强拒绝保证作用域明确限定在**可管理与可观测的插件集合内**。
2. **物理设备池分配引擎互斥**：同一物理设备集合不可同时挂载 `device-plugin` 与 `dra` 分配引擎（除非显式划分为互不重叠的物理分区）。
3. **元数据角色分离**：严格区分 `single-publisher`（独占写入，如设备注册清单）、`protocol-coordinator`（按 HAMi 协议阶段协调，如节点锁、握手时间、Pod 待分配/已分配注解；严禁模拟插件重写调度器自有字段）与 `read-only-observer`。
4. **节点级规划 vs 容器级投影分离**：
   - **节点级规划（Node-Level Planning）**：`/sys/bus/pci`、`/proc/modules`、`/sys/module`、`/dev/dri`、NFD `features.d`、CDI 目录由节点级统一渲染器跨厂商合并规划与编号，防止跨厂商覆盖；
   - **容器级投影（Container-Level Projection）**：每个业务容器的 `LD_PRELOAD`、环境变量、设备节点与受限配置目录按该容器的 `AllocationSet` 独立投影，互不干扰。
5. **活动分配保护**：设备池存在未释放的活动 `AllocationSet` 时，拒绝原地切换 `ownershipPlan` 或 `fidelity`（须排空负载或显式撤销）。

### 2.3 L1 三级可验收能力分层

| L1 等级 | 核心能力 | 验收目标 |
| :--- | :--- | :--- |
| **L1-A（资源注册与调度）** | 整卡/虚拟资源注册、`proto.Size()` 最坏态预算校验、动态资源增删、单卡健康与 `Allocatable` 联动、节点标签与注册 Annotation | Default Scheduler / Volcano / HAMi 过滤与打分正确选中或排除节点 |
| **L1-B（HAMi 分配事务闭环）** | 独立 `AllocationProvider` 实现主/从资源分配事务、节点锁归属校验、WAL 崩溃恢复、多容器拆解、失败回滚与释放清理 | 多 Pod 并发/乱序分配、中断恢复、重建与删除时，节点锁无死锁、配额准确扣减与归还 |
| **L1-C（工作负载可见性）** | 基于 `AllocationSet` 为每个容器生成独立 `allocations/<set-uid>/` 目录视图、Env 与 `kmock-smi` 视图 | 容器内仅可见获批设备 ID、显存与算力配额；无 GPU Pod 强制返回 0 设备 |

---

## 3. 四大厂商软硬件契约矩阵与证据等级

### 3.1 证据等级与版本化证据索引（R-P1-09）

所有厂商契约条目均标注证据等级，并在 Phase 0 建立 `docs/vendors/evidence-index.yaml`（记录来源链接/文件、目标组件版本、适用 SKU、取证日期、证据等级与对应 Golden 样本路径）：

| 等级 | 含义 | 允许用于 |
| :---: | :--- | :--- |
| **A** | 已有真实硬件采集样本及目标原生组件回归测试验证 | 生产级契约承诺 |
| **B** | 厂商官方文档、SDK 头文件或锁定版本上游真实源码证实 | Phase 1 正式开发基线 |
| **C** | 社区绑定代码或公开资料支持，尚未在目标驱动/镜像版本实测 | 仅作原型参考，须在 Phase 0 核验升级 |
| **D** | 架构推断或待真机确认项 | **禁止**进入 L2 交付承诺，必须先经 Phase 0 取证 |

### 3.2 四大厂商硬件与底层系统契约矩阵

| 契约维度 | NVIDIA GPU | 华为昇腾 Ascend NPU | 沐曦 MetaX GPU | 百度昆仑芯 KunlunXin XPU |
| :--- | :--- | :--- | :--- | :--- |
| **典型 SKU 与 PCI Vendor/Device ID** | Vendor `0x10de` `[B]`；A100-SXM4-40GB `0x20b0` `[B:Mokka]`、A100-80GB `0x20b2` `[B]`、H100-SXM `0x2330` `[B:Mokka]`、L40S `0x26b9` `[B:Mokka]` | Vendor `0x19e5` `[B]`；910B `0xd802` `[C]`、910A `0xd801` `[C]`、310P `0xd500` `[C]`（按实际 SKU 取证） | Vendor `0x9999` `[B]`；C500 常见 `0x4001`/`0x4000` `[C]`（其余子型号 `[D]`） | Vendor `0x1d22` `[B]`；部分卡型 PF `0x3684` / VF `0x3685` `[C]`（不可假设覆盖全部 K200/R200/R300/P800 `[D]`） |
| **PCI Class** | `0x030200` (3D) / `0x030000` (VGA) `[B]` | `0x120000` `[C]` | `0x038000` / `0x030200` `[C]` | `0x120000` `[C]` |
| **内核模块 (`lsmod`)** | `nvidia`, `nvidia_uvm`, `nvidia_modeset`, `gdrdrv`, `nvidia_fs`, `nvidia_peermem` `[B:Mokka]` | `drv_davinci_intf_host`, `drv_devmng_host`, `drv_pcie_host` `[C]` | `metax` 及 DRM 相关模块 `[C]` | `xpu` / XRE 内核模块 `[D]` |
| **字符设备 (`/dev/*`)** | `/dev/nvidia{0..N}` (195:N), `/dev/nvidiactl` (195:255), `/dev/nvidia-uvm`（Mokka 模拟用主设备号 510，真实驱动为动态分配 `[B]`） | `/dev/davinci{0..N}`, `/dev/davinci_manager`, `/dev/devmm_svm`, `/dev/hisi_hdc` `[B]`（主次号按驱动版本采集 `[D]`） | `/dev/mxcd`, `/dev/dri/renderD*`, `/dev/dri/card*`（及部分版本 `/dev/mxnd` `[C/D]`） | `/dev/xpu{0..N}`, `/dev/xpuctrl` `[C/D]` |
| **特征路径** | `/proc/driver/nvidia/{version,params,gpus/<bdf>/information}`, `/run/nvidia/driver` `[B:Mokka]` | `/usr/local/Ascend/driver/{version.info,lib64/}` `[B]` | `/opt/mxdriver/lib/`, `/opt/maca/lib/`, `/sys/class/drm/renderD*` `[C]` | `/usr/local/xpu/`, `/opt/kunlun/`, `/sys/class/xpu/` `[D]` |
| **核心管理库与 ABI** | `libnvidia-ml.so.1`（需支持带版本符号与结构体如 `nvmlDeviceGetMemoryInfo_v2` `[B:Mokka]`） | `libdcmi.so` (+ `libdrvdsmi_host.so`)：`dcmi_init`, `dcmi_get_card_list`, `dcmi_get_device_id_in_card`, `dcmi_get_device_health`, `dcmi_get_device_errorcode_v2` `[B]` | `libmxsml.so`：`mxSmlInit`, `mxSmlGetDeviceCount` `[B]`；完整结构体与 ABI 待 SDK 核验 `[D]` | `libxpuml.so`：公开 `go-xpuml` 见 `DeviceGetUtilizationRates` 等 `[C]`，真实 C 符号须经目标 `xpuml.h` 与 `nm -D` 核验 `[D]` |
| **运行时初始化库** | `libcuda.so.1` / `libcudart.so.12` `[B:Mokka]`（需明确与 `HAMi-core` 组合边界） | `libascendcl.so` / `libruntime.so` `[C/D]` | `libmcruntime.so` / MACA 运行库 `[D]` | `libxpurt.so` / `libxpuapi.so` `[C/D]` |
| **原生 Exporter** | `dcgm-exporter`（指标名随版本变化，如 `DCGM_FI_DEV_GPU_TEMP` vs `DCGM_FI_DEV_GPU_TEMP_CELSIUS` `[B:Mokka]`，须锁版本） | `npu-exporter`（基于 `libdcmi.so` `[B]`） | `metax-exporter` / `mx-exporter` `[C/D]` | `xpu-exporter` `[C/D]` |
| **高速互联** | NVLink / NVSwitch / IB `[B]` | HCCS / RoCE `[B]` | MetaXLink / PCIe Switch `[C]` | XPU-Link / PCIe `[C/D]` |

### 3.3 HAMi 多厂商版本化四阶段协议矩阵（锁定基线：`HAMi v2.10.0`）

明确区分 **调度器写入职责** 与 **设备插件/同步器职责**，严禁模拟插件重写调度器自有字段：

| 厂商与协议模式 | 主事务资源（Primary） | 1. 节点注册与握手（插件/同步器侧） | 2. 调度约束与请求换算（调度器侧 / Codec 对齐） | 3. Pod 分配注解（调度器写 `to-allocate` → 插件消费并写 `allocated` / 清理） | 4. 版本边界与防坑要点 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **NVIDIA vGPU** `[B]` | `nvidia.com/gpu` | `hami.io/node-nvidia-register` (JSON)、`hami.io/node-nvidia-score`、`hami.io/node-handshake`（由 `CheckHealth` 协写） | `gpumem` (MB/factor)、`gpucores` (%)、`gpumem-percentage`；支持 `deviceListStrategy` 差异 | 节点锁 `hami.io/mutex.lock` + `hami.io/vgpu-devices-to-allocate` → `hami.io/vgpu-devices-allocated` + `hami.io/vgpu-time`；多容器拆解 | 注意 Mokka 本地示例用 HAMi `2.11.0`，与 `2.10.0` 基线不可混用为同一兼容证明 |
| **昇腾 Ascend** `[B]` | `huawei.com/<chip>`（如 `huawei.com/Ascend910B4`） | `hami.io/node-register-<commonWord>` (JSON，含 `custominfo.NetworkID`)、`hami.io/node-handshake-<commonWord>`、`hami-vnpu-core`（节点级信号） | **`v2.10.0` 软切分每卡固定 100**（单请求 >100 截断至 100，`effectiveTotalCore=100`，**`v2.10.0` 不支持 `deviceCoreScaling` 超分**，超分仅列为高版本差异特性）；`MutateAdmission` 填充默认显存，再经 `MemoryFactor` 换算；Pod 侧 `huawei.com/vnpu-mode: hami-core` | `hami.io/<commonWord>-devices-to-allocate` → `hami.io/<commonWord>-devices-allocated` + 运行时分配 JSON `huawei.com/<commonWord>` + `predicate-time` | `v2.10.0` 默认 `Ascend910B4` 模板为 **`vir05_1c_8g` (8 GiB)** 与 **`vir10_3c_16g` (16 GiB)**，默认 `memoryFactor: 1`；软切模式与硬切模板节点级互斥 |
| **沐曦 整卡 (`gpu`)** `[B]` | `metax-tech.com/gpu` | 整卡 `metax-tech.com/gpu` Capacity + `metax-tech.com/gpu.topology.{losses,scores}` | 独立于 sGPU 的整卡拓扑调度 | `hami.io/metax-gpu-devices-to-allocate` → `hami.io/metax-gpu-devices-allocated` | 整卡与 sGPU 必须拆分为两套独立协议 Codec |
| **沐曦 sGPU (`sgpu`)** `[B]` | `metax-tech.com/sgpu` | `metax-tech.com/node-gpu-devices` + 拓扑矩阵 | `vcore` (%)、`vmemory`（裸整数按 GiB，带单位 Quantity 如 `2048Mi`/`1Gi` 换算为 MiB，须固化整数截断与零值规则）；QoS 枚举为 **`BestEffort` / `FixedShare` / `BurstShare`**；含 `sgpu-app-class` 与 `online/offline` 特殊 QoS 规则 | `hami.io/metax-sgpu-devices-to-allocate` → `hami.io/metax-sgpu-devices-allocated` + 厂商原生分配 JSON + 时间戳 | Phase 1 仅建原型，完成 `L1-B` 实测验收后在 Phase 2 正式支持 |
| **昆仑芯 整卡 (`xpu`)** `[B]` | `kunlunxin.com/xpu` (或 `baidu.com/xpu`) | 整卡 Capacity + NUMA 拓扑 | `baidu.com/use-gpuuuid`、`baidu.com/nouse-gpuuuid` | `hami.io/kunlun-allocated`、`BAIDU_COM_DEVICE_IDX`（含多容器编码规则） | 整卡与 vXPU 拆分建模 |
| **昆仑芯 vXPU (`vxpu`)** `[B/C]` | `kunlunxin.com/vxpu` | `hami.io/node-register-xpu`、`hami.io/node-handshake-xpu` | `kunlunxin.com/vxpu-memory`（单 XPU 整数 MiB + 共享分区粒度与拓扑约束） | `hami.io/xpu-devices-to-allocate` → `hami.io/xpu-devices-allocated` | **严禁混淆 `SR-IOV VF`、`vXPU` 与 HAMi 逻辑切片**；Phase 0 须核验目标版本分区消费方与释放动作 |

---

## 4. 统一数据模型、身份体系与分配账本

### 4.1 稳定身份、资源单位与端点分离模型（R-P1-02）

为解决一卡多字符设备/多 DRM 节点、一卡映射数万虚拟显存 kubelet Device ID、动态分区（MIG/vNPU/VF）删除重建不串号、以及 Profile 重排/重启保持身份稳定，将身份体系拆为三层：

```go
// 1. 稳定硬件与分区身份（重启/Profile 数组重排保持不变）
type DeviceIdentity struct {
    UID                 string     // 确定性生成：sha256(nodeName + groupName + stableSlotKey + partitionGen)
                                   // 持久化至 /var/lib/kmockgpu/state/inventory-ids.json；重排不漂移
    Vendor              VendorID
    GroupName           string
    ParentUID           string     // Card -> Chip -> MIG GI -> MIG CI / PF -> VF
    Kind                DeviceKind // physical_card | chip | mig_gi | mig_ci | vnpu | sgpu_slice | sriov_vf
    PartitionGeneration uint64     // 动态分区删除重建时单调递增，确保新分区绝不继承旧 UID

    PhysicalCardID      int        // 物理卡槽位（昇腾 card_id）
    CardLocalID         int        // 卡内芯片编号（昇腾 device_id_in_card）
    PhysicalIndex       int        // 节点级物理序号
    LogicalIndex        int        // 节点级逻辑序号（容器内另有独立 ContainerLogicalIndex）
    VendorUUID          string
    SerialNumber        string

    OriginalBDF         string     // Profile 原始 BDF
    EffectiveBDF        string     // PCI Domain 冲突重映射后的实际 BDF
    NUMANode            int
    NetworkID           int
}

// 2. 逻辑调度资源单位映射（解决 1 物理设备 <-> N 虚拟显存 Device ID）
type ResourceUnitIdentity struct {
    ResourceName   string   // 如 nvidia.com/gpu 或 huawei.com/Ascend910B4-memory
    KubeletDevID   string   // 注册给 kubelet 的稳定 Device ID（整卡绑定 DeviceUID；虚拟池按 deterministic 区间编码）
    OwnerDeviceUID string   // 归属物理/分区 DeviceUID（全局虚拟显存池为空，由 AllocationSet 绑定具体卡）
    UnitScaleBytes uint64   // 显存单位缩放因子（如 1 MiB * memoryFactor）
}

// 3. 内核与用户态端点映射（解决 1 物理设备 <-> 多字符设备 / 多 DRM 节点）
type DeviceEndpoint struct {
    DeviceUID   string
    Kind        EndpointKind // chardev | drm_card | drm_render | pci_func | sysfs_class
    Path        string       // 如 /dev/davinci0、/dev/dri/renderD128
    Major       uint32       // 由节点级 KernelNumberAllocator 统一分配并避让真实宿主占用
    Minor       uint32
}
```

**节点级内核编号协调器（`KernelNumberAllocator`）**：启动时扫描宿主机真实 `/proc/devices`、`/sys/bus/pci/devices`、`/dev/dri` 与已持久化映射表，统一分配并持久复用 PCI Domain 重映射、字符设备 major/minor（默认优先采用保留/不冲突主设备号或厂商标准号避让宿主实卡）、DRM `cardN`/`renderDN` 编号，避免跨厂商或与宿主机冲突。

### 4.2 严格量纲与逐卡故障核算模型（R-P0-06 / R-P1-05）

- **内部规范单位（消除千分比/基点歧义）**：
  - 显存：`uint64` **bytes**；
  - 算力百分比配额：统一为 **`ComputeBasisPoints int64`（`10000 = 100.00%`）**；
  - 物理核心数（`AICores`、`AICPUs`、`SMCount`）与超分比例（`CoreScaling`、`MemoryScaling`）分别独立建模，绝不混用；
  - 温度：`int64` **milli°C**；功耗：`int64` **mW**；带宽：`uint64` **bytes/s**。
- **逐健康卡容量核算（彻底消除故障卡配额重复扣减）**：
  当节点 4 张卡中有 2 张已分配、其中 1 张已分配卡发生故障时，不能使用全局减法 `Schedulable - Allocated`（否则会把已故障卡上的分配从健康卡中重复扣减）。必须分账并**逐健康卡汇总**：

```text
PhysicalCapacity            = Σ_{d ∈ All} d.Physical
HealthyCapacity             = Σ_{d ∈ Healthy} d.Physical
SchedulableCapacity         = Σ_{d ∈ Healthy} d.Schedulable
HealthyAllocatedQuota       = Σ_{d ∈ Healthy} d.Allocated
UnavailableAllocatedQuota   = Σ_{d ∈ Unhealthy} d.Allocated   (故障卡上尚未被外部控制器驱逐的存量分配)
ReservedQuota               = Σ_{d ∈ Healthy} d.Reserved      (正在进行中的 Allocating 预留)
AvailableHealthyQuota       = Σ_{d ∈ Healthy} max(0, d.Schedulable - d.Allocated - d.Reserved)
```

同时明确三组数值的边界：**模拟器内部 `AvailableHealthyQuota`**、**Kubernetes `Node.Status.Allocatable`**（kubelet 在收到 `Unhealthy` 后扣减 `Allocatable`、保留 `Capacity`、不自动释放存量 Pod 请求）以及 **HAMi 调度器缓存视图** 三者分轨观测、按各自收敛周期验收（验证于 `P0-T08`）。

#### 修订后的昇腾 Profile 示例（已对齐 HAMi `v2.10.0` 默认契约与 `memoryFactor` 联动）

```yaml
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: ascend-910b4-l1-node
spec:
  randomSeed: 20261217
  kernelLog:
    mode: simulated                 # disabled | simulated | host（三态，消除 enabled 歧义）
    hostWriteAuthorized: false      # 仅 mode=host 且此项为 true 时才允许写宿主 /dev/kmsg
  nodeTopology:
    numaNodes:
      - { id: 0, cpuList: "0-31", memoryBytes: 274877906944 }
      - { id: 1, cpuList: "32-63", memoryBytes: 274877906944 }
    pciRootComplexes:
      - { id: "pci0000:00", numaNode: 0 }
      - { id: "pci0000:80", numaNode: 1 }

  acceleratorGroups:
    - name: ascend-910b4-pool
      vendor: ascend
      fidelity: l1
      ownershipPlan:
        resources:
          - { resourceName: "huawei.com/Ascend910B4", publisher: kmockgpu, allocationEngine: device-plugin }
          - { resourceName: "huawei.com/Ascend910B4-memory", publisher: kmockgpu, allocationEngine: device-plugin }
          - { resourceName: "huawei.com/Ascend910B4-core", publisher: kmockgpu, allocationEngine: device-plugin }
        annotations:
          - { key: "hami.io/node-register-Ascend910B4", role: single-publisher }
          - { key: "hami.io/node-handshake-Ascend910B4", role: protocol-coordinator }
          - { key: "hami.io/mutex.lock", role: protocol-coordinator }
        metricsPublisher: kmockgpu
        hardwareSurfaces: disabled
      model: "Ascend910B4"
      driverVersion: "24.1.rc2"
      count: 4
      slots:                        # 显式稳定槽位键，数组重排不影响 DeviceIdentity.UID
        - { slotKey: "card-0", pciBDF: "0000:01:00.0", numaNode: 0, networkID: 0 }
        - { slotKey: "card-1", pciBDF: "0000:02:00.0", numaNode: 0, networkID: 1 }
        - { slotKey: "card-2", pciBDF: "0000:81:00.0", numaNode: 1, networkID: 2 }
        - { slotKey: "card-3", pciBDF: "0000:82:00.0", numaNode: 1, networkID: 3 }
      resources:
        physical:
          memoryBytes: 34359738368  # 32 GiB
          aiCores: 20
          aiCPUs: 7
          powerLimitMilliWatts: 350000
        allocatable:
          memoryBytes: 34359738368
          computeBasisPoints: 10000 # 100.00%（对齐 HAMi v2.10.0 每卡 100 基线）
        sharing:
          maxInstances: 4
        registration:
          memoryUnit: MiB
          memoryFactor: 2           # 注：HAMi v2.10.0 默认值为 1，但 4x32GiB factor=1 约 4.27 MiB 超出 gRPC 默认 4 MiB 上限；
                                    # 采用 factor=2 (65536 单位 ≈ 2.11 MiB) 时，必须同步修改 hami-scheduler-device ConfigMap 并经 P0-T07 校验双向换算
          roundingPolicy: ceil      # ceil | floor | reject-non-divisible
          maxListAndWatchBytes: 3145728 # 每次 ListAndWatch 发送前对实际 protobuf 执行 proto.Size() 校验（含 Unhealthy 最坏态）
      hami:
        enabled: true
        compatibilityVersion: v2.10.0
        configSource:
          namespace: kube-system
          name: hami-scheduler-device
        allocationProtocol: ascend-vnpu
        nodePartitionMode: hami-vnpu-core # hami-vnpu-core (软切分) | template (硬切模板)，节点级互斥；
                                          # 软切模式下忽略硬切 templates 仅用于兼容校验，硬切模式下不注册 -core
      extensions:
        ascend:
          commonWord: "Ascend910B4"
          # 对齐 HAMi v2.10.0 默认 Ascend910B4 模板（如需自定义模板须同步更新 HAMi ConfigMap）
          vnpuTemplates:
            - { name: "vir05_1c_8g", aiCore: 5, aiCPU: 1, memoryBytes: 8589934592 }
            - { name: "vir10_3c_16g", aiCore: 10, aiCPU: 3, memoryBytes: 17179869184 }
```

> [!IMPORTANT]
> **消息预算最坏态校验（P0-09 闭环）**
> gRPC-Go 默认客户端接收消息上限为 **4 MiB**（`4,194,304` 字节）。因为 `Unhealthy` 字符串比 `Healthy` 更长且附加 `TopologyInfo` 或稳定 ID 均会增加体积，因此：
> 1. 启动校验阶段按**全量 `Unhealthy` + 完整 `TopologyInfo` 最坏态**估算 `proto.Size()`，超预算拒绝启动；
> 2. 每次 `ListAndWatch` 实际发送前再次执行 `proto.Size()` 检查，禁止发送超限响应；
> 3. `HAMiCodec` 启动时比对 `hami-scheduler-device` ConfigMap 中的 `memoryFactor` 与本地配置，不一致则 Fail-Closed 拒绝启动，防止调度器与插件换算脱节（验证于 `P0-T07`）。

### 4.3 两阶段 Allocation Ledger 与容器级 `AllocationSet`（R-P0-02 / R-P0-03）

为解决 `Device Plugin AllocateRequest` 与 `PodResources v1` 均不含 `PodUID`，以及“单容器申请多卡/多资源”与“单容器对应单一受限目录 `allocations/<set-uid>/`”的基数矛盾，采用 **两阶段解析 + 容器级聚合** 模型：

```text
[DP Allocate / PodResources v1 / HAMi Pod Annotation / DRA Claim]
        │
        ▼
  AllocationObservation (原始观测：允许缺少 PodUID 或字段不全)
        │  ── 身份解析器：结合 Pod Informer、创建时间、容器状态、事务 Journal 与冲突检测
        │  ── 无法唯一确定 PodUID 时转入 Unresolved 隔离态（绝不猜测绑定、绝不扩大授权）
        ▼
  ResolvedAllocation (权威去重键: PodUID + ContainerName + ResourceName + DeviceUID + PartitionUID)
        │  ── 持久化写入 /var/lib/kmockgpu/state/ledger.wal (fsync)
        ▼
  AllocationSet (容器级授权聚合，1 容器 <-> 1 AllocationSet <-> 1 allocations/<set-uid>/ 目录)
        │
        ├──> ContainerAllocationView (供 UDS / snapshot.json / kmock-smi 消费)
        └──> Synthetic Telemetry Input (仅驱动默认遥测，人工覆写始终优先)
```

```go
// 容器级授权集合：解决单容器多卡/多资源与单目录隔离的 1:1 绑定
type AllocationSet struct {
    UID           string            // 对应 /run/kmockgpu/allocations/<UID>/（重启期间目录 inode 保持不变）
    NodeName      string
    PodUID        string            // 权威 Pod 身份，彻底隔离同名 Pod 快速重建
    Namespace     string
    PodName       string
    ContainerName string
    Generation    uint64            // 容器重建/重启单调递增
    TxKey         string            // 幂等事务键: sha256(PodUID + ContainerName + PendingAnnotationHash)
    Entries       []AllocationEntry // 持有一或多个设备/分区分配明细
    Phase         AllocationPhase   // Reserved | Allocating | Bound | Running | Releasing | Released | Failed | Unresolved
    Revision      uint64
}

type AllocationEntry struct {
    Vendor             VendorID
    ResourceName       string
    DeviceUID          string
    PartitionUID       string
    MemoryBytes        uint64
    ComputeBasisPoints int64       // 10000 = 100.00%
    Source             AllocationSource
}
```

#### HAMi 多资源分配事务协议（R-P0-02 闭环）

针对 kubelet 逐个无序调用同一容器的多个扩展资源（整卡 / 显存 / 算力 / 百分比）的事实：

1. **主/从资源分工**：每种 HAMi 协议在 `HAMiCodec` 中定义唯一的**主事务资源**（见 §3.3 表格）与若干从属资源。所有资源的 `Allocate()` 共享节点内基于 `TxKey` 的**事务协调器**，不依赖 kubelet 调用顺序：
   - 无论主资源还是从属资源先到达，事务协调器均按 `HAMiCodec` 定位唯一待分配 Pod 与目标容器（若无法唯一匹配则拒绝或转 `Unresolved`），以 `TxKey` 查重；
   - **仅在主事务提交点执行一次**：消费 `*-devices-to-allocate` 注解、写入 `*-devices-allocated`、持久化 `AllocationSet` 至 Ledger WAL 并创建/刷新 `allocations/<set-uid>/`；从属资源的 `Allocate()` 仅校验同一事务上下文并返回非冲突响应（避免多个 `AllocateResponse` 重复声明相同挂载目标）；
2. **节点锁归属与安全释放**：锁记录 `(NodeName, PodUID, LockGeneration, AcquiredAt)`，解锁前严格比对 `PodUID + LockGeneration`，杜绝迟到请求误解新 Pod 的锁；
3. **崩溃恢复与失败补偿（WAL 四状态点）**：
   - `JournalPrepared` 前崩溃：无副作用，等待重试；
   - `JournalPrepared` 后、`AnnotationConsumed` 前崩溃：重启核对 Pod 注解未被消费，回滚 Journal；
   - `AnnotationConsumed` 后、`AllocateResponse` 返回前崩溃：重启核对 Pod 当前状态（若容器已创建则确认 `Bound`；若 kubelet 重试则按 `TxKey` 幂等重放；若 Pod 已 `Failed`/删除则执行回滚并安全解锁）；
   - 容器创建失败或 Pod 被强制删除：Pod Informer 触发 `Releasing → Released`，回收 `AllocationSet`、撤销目录访问权限并确保节点锁释放（验证于 `P0-T01 / P0-T02 / P0-T03 / E07`）。

### 4.4 遥测与人工覆写分离优先级

```text
1. Physical Hardware Inventory      -> 静态物理规格与拓扑
2. Allocation Ledger                -> 权威分配配额、容器可见范围与健康卡逐卡可用度
3. Synthetic Telemetry Model        -> 默认遥测 = 基础底噪 + 分配驱动的合成占用
4. Explicit Runtime Overrides       -> 人工 kmockctl 覆写（存在时优先于 Synthetic Telemetry，永不被 AllocWatch 覆盖）
5. Fault Projection                 -> 故障状态对查询返回码、健康度、指标与事件的最终投影
```

运行时覆写使用 `overrides.yaml` + 独立稳定 `.lock` 锁文件 + 原子 `rename` + TTL/OperationID/版本冲突校验，按稳定 `DeviceUID` 定向。

---

## 5. 核心子系统详细设计

### 5.1 能力拆分的厂商插件接口（R-P1-01 / P2-03）

所有**状态投影接口**读取不可变 `ImmutableView`，所有**外部副作用**通过受控协议接口显式执行，失败通过 `error` 或结构化结果类型表达：

```go
// 基础必选接口
type Vendor interface {
    ID() VendorID
    Capabilities() Capabilities
    ValidateProfile(group AcceleratorGroupSpec) error
    BuildInventory(node NodeMeta, group AcceleratorGroupSpec) (Inventory, error)
}

// 状态投影可选接口（只读 ImmutableView，无直接外部副作用）
type ResourceProvider interface {
    BuildResources(view ImmutableView) ([]ResourceSpec, error)
}

type HardwareRenderer interface {
    PlanArtifacts(ctx context.Context, view ImmutableView) (ArtifactPlan, error)
}

type FaultTranslator interface {
    Translate(view ImmutableView, fault FaultSpec) (FaultProjection, error)
}

type MetricsProvider interface {
    Collect(view ImmutableView) ([]MetricSample, error)
}

type CLIProvider interface {
    Execute(ctx context.Context, req CLIRequest) CLIResult // 含 Stdout / Stderr / ExitCode / Err
}

// 外部协议协调可选接口（受控副作用与版本化编解码）
type AllocationProvider interface {
    PrimaryResourceName() string
    Allocate(ctx context.Context, req AllocationRequest) (AllocationResult, error)
    ReconcileAllocations(ctx context.Context, snap AllocationSnapshot) error
}

type HAMiCodec interface {
    CompatibilityVersion() string
    ParseSchedulerConfig(raw []byte) (HAMiVendorConfig, error)
    EncodeNodeRegistration(view ImmutableView) (MetadataPatch, error)
    EncodeHandshake(view ImmutableView, now time.Time) (MetadataPatch, error)
    ConvertPodRequest(pod PodView, cfg HAMiVendorConfig) (NormalizedRequest, error)
    ConsumePendingAllocation(pod PodView, container string) (PendingAllocation, MetadataPatch, error)
    EncodeAllocationResult(set AllocationSet) (MetadataPatch, error)
    EncodeAllocationFailure(txKey string, cause error) (MetadataPatch, error)
}
```

### 5.2 Per-Surface Revision、发布顺序与失败补偿（R-P1-04 / R-P1-08）

明确区分 Stage 屏障与 Apply 分表面发布，为每个外部表面维护独立的 `desiredRevision` / `observedRevision`、重试退避与失败补偿规则：

1. **新增容量/设备发布顺序**：必须等待依赖表面就绪后才对外发布（如先 `Inventory + HardwareSurfaces + UDS 目录`，后 `CDI / DevicePlugin / HAMi Registration`），防止调度器把 Pod 调度到未就绪设备上；
2. **撤销容量与故障隔离优先本地阻断**：发生故障或撤销资源时，先在 Agent 内存与 `AllocationProvider` 本地阻断该设备的新分配，再向 Device Plugin `ListAndWatch`、HAMi 注册注解与监控表面异步传播；
3. **版本防倒退**：任何表面的异步重试在提交前必须检查 `attemptRevision >= surface.observedRevision`，禁止滞后的旧版本重试覆盖新状态；
4. **表面级补偿（禁止全表面回滚）**：单个表面 Apply 失败时仅对该表面按退避重试并标记降级，绝不将其他已更新的表面整体回滚至旧版本（避免复活已故障或已撤销的设备）；
5. **动态资源类型增删与卸载恢复**：自研 Device Plugin 管理器支持运行期注册/注销资源类型（例如昇腾软切↔硬切切换时准确撤销 `-core` Socket，并兼容 kubelet 清理延迟）；监听 `/var/lib/kubelet/device-plugins/kubelet.sock` 重建自动重注册；DaemonSet 卸载或异常重启后，能依据持久化状态回收遗留 Socket、受控 Labels/Annotations 与挂载。

### 5.3 L2 管理库 `.so`、目录隔离 UDS 与 Mokka 隔离护栏

#### 5.3.1 Thin C Shim + 目录隔离 UDS 与重启/撤销语义（R-P1-03）

```text
/run/kmockgpu/
├── admin/                        # 仅 root / kmockctl / agent 可访问，绝不挂载进业务或监控容器
│   └── control.sock
├── management/                   # 仅匹配集群受控管理白名单的组件可挂载（如原生 Exporter / DP）
│   ├── state.sock
│   └── snapshot.json
└── allocations/
    └── <alloc-set-uid>/          # 业务容器仅绑定挂载自身 AllocationSet 的父目录
        ├── state.sock            # 服务端按目录绑定该 AllocationSet 视图（只读查询，禁写控制）
        └── snapshot.json         # 仅含该容器获批 visibleDevices 与配额
```

**强制工程约束**：
- **父目录 inode 保持不变**：Agent 重启时，对已持久化且仍活跃的 `AllocationSet`，**必须复用原有 `allocations/<set-uid>/` 目录本身（严禁删重建目录）**，仅在目录内重建 `state.sock` 并原子 `rename` 刷新 `snapshot.json`，保证存量容器持续发现新 inode 自动重连；
- **`agentEpoch` 与过期快照校验**：每次 Agent 启动生成单调递增持久化 `agentEpoch`；快照携带 `schemaVersion / agentEpoch / revision / allocationSetUID / generatedAt / expiresAt / visibleDevices`；过期快照对健康查询返回未知/异常错误、对可见性 Fail-Closed（绝不扩权）；
- **撤销顺序（防释放后重连）**：当 `AllocationSet` 进入 `Releasing` 时，按严格顺序执行：`Ledger 标记 Revoked 并落盘 → 服务端断开该目录上所有活跃 UDS 连接并拒绝新握手 → 删除目录内 state.sock 与 snapshot.json → 容器终止后清理空目录`；Agent 重启加载 Ledger 时跳过已 `Revoked/Released` 记录，确保已撤销分配绝不能重新获得访问权限（验证于 `P0-T09`）；
- **容器权限与 C 客户端生命周期**：兼顾 `runAsNonRoot`、UID/GID、`fsGroup`、只读根文件系统及 SELinux/AppArmor（遵循 `unix(7)` 连接权限，于 `P0-T10` 实测）；`libkmock_client.a` 实现 `Init/Shutdown` 引用计数、`pthread_atfork` 锁/连接重置、阻塞 API 超时取消、`dlclose()` 安全回收回调线程与协议版本协商；每个厂商 `.so` 配备自动化 ABI 校验（`SONAME`、符号版本、`sizeof/offsetof`、返回码、`nm -D`）。

#### 5.3.2 NVIDIA 桥接 Mokka 的强制隔离护栏（R-P0-01 闭环）

结合本地 Mokka 源码已核实的三项冲突行为（`engine.go:820-855` 无设备节点返回 `nil`、`config.go:68-116` 配置缺失回退默认 8 GPU、`adjust.go:199-239` & `spec.go:101-115` 挂载可写配置目录支持 `nvidia-smi -r`），Phase 1 集成固定版本 Mokka 时强制遵守以下隔离红线（全量纳入 Phase 0 门禁 `P0-T04 / P0-T05 / P0-T06`）：

1. **禁止向任何非管理容器挂载节点级可写配置目录**：业务容器挂载的 Mokka 配置目录一律为**按 `AllocationSet` 生成的只读目录 (`ro`)**；容器内 `nvidia-smi --gpu-reset` 等修改节点级 `overrides.yaml` 的操作一律拒绝或仅在显式开启的测试沙箱中允许（设备重置统一走 `admin/control.sock`）。
2. **`EmptyView` 不可被环境变量与默认配置绕过**：未获批 NVIDIA 设备的容器，绝不单纯依靠 `MOCK_NVML_VISIBLE_DEVICES=none` 环境变量隔离；必须交付受控的**零设备只读配置**（或在 Phase 0 验证后对 Mokka 施加最小补丁：禁止在受控模式下无配置回退默认 8 卡、并在无设备节点时默认 Fail-Closed 返回 0 设备）。
3. **`AllocationView` 与同卡共享配额明确归属**：
   - 整卡/子集分配：管理库配置、设备节点与 `AllocationSet` 严格一致，容器内仅暴露获批 GPU；
   - 同卡共享配额（两个 Pod 共享同一物理卡）：在 Phase 0 (`P0-T05`) 明确并验证以下两条路径之一——**路径 A**：由 kmockgpu 为每个 `AllocationSet` 生成独立受限 `config.yaml`（直接裁剪该容器可见显存与核心配额）；**路径 B**：集成锁定版本的 `HAMi-core`（须同步验证与目标 `HAMi v2.10.0` 的兼容性，而非直接假设 Mokka 的 `2.11.0` 示例兼容）。
4. **`ManagementView` 受控授权**：仅授予匹配集群管理员配置的 `(Namespace, ServiceAccount, LabelSelector)` 白名单的监控/插件 Pod（如 `nvidia-device-plugin`、`dcgm-exporter`），普通业务 Pod 自行添加任何 Annotation 均无法获取全节点视图。

### 5.4 运行时兼容矩阵与能力探测（R-P1-06）

| 运行环境 | 真实运行时约束 | 主交付路径 | 降级策略与分级支持声明 |
| :--- | :--- | :--- | :--- |
| **Kind / containerd 1.7** | **NRI 默认关闭**，需显式配置启用；NRI 请求 CDI 依赖 1.7.30+ 补丁 | L1 走 `Allocate()`；L2 启用 NRI 后默认按受限目录 + 分配设备集合交付（注：Mokka 中 `raw/cdi` 主要控制**未分配管理容器**设备获取，已分配容器沿用原有分配集） | 未启 NRI 时 L1 正常，L2 拒绝无隔离注入并输出清晰诊断 |
| **containerd 2.0 / 2.1+** | 2.0+ NRI 默认开启，但 **2.0.x 存在 NRI 请求 CDI 丢设备缺陷**（2.1+ 修复） | L2 启用 NRI；2.0.x 强制使用 `raw` 模式，2.1+ 支持 `raw/cdi` | 由 `kmockctl doctor` 探测版本与实际注入能力决定模式 |
| **K3s（嵌入式 containerd）** | 内置 containerd 版本与 NRI 状态随 K3s 发行版及 `config.toml.tmpl` / `config-v3.toml.tmpl` 配置变化，**不假定默认无 NRI，一律实测探测** | **L1 按 L1-A/B/C 分级验证**；NRI 探测通过时才允许启用 L2 | 不使用 Mutating Webhook 伪装替代分配后设备交付；未启用 NRI 时 L2 标为不支持/明确拒绝 |
| **Go vs C 消费者读 `/sys` `/proc`** | Go 直接系统调用与静态二进制**绕过 `LD_PRELOAD`（`libmockfs.so` 无效）** | Go 消费者走只读 `overlayfs` 合并 `/sys` + 静态 `procfs-hook`（需 Linux 5.12+：`openat2` + `open_tree` + **`mount_setattr`** + `move_mount`）；C 工具辅以通用 `libmockfs.so` | 旧内核不支持上述 Mount API 时，`doctor` 明确标示 `/proc/driver` 注入不可用 |

**节点诊断命令 `kmockctl doctor --node <name>`**（及 `explain` / `diff`）：自动探测 NRI Socket、containerd 版本与 CDI 解析、kubelet Socket、overlayfs/Linux 5.12 Mount API、`CAP_MKNOD`、SELinux/AppArmor，以及 kubelet 实际的 `TopologyManager` 与 `CPUManager` 策略（注：仅上报 `TopologyInfo.Nodes` 不保证 Topology Manager 生效，须核验 kubelet 策略非 `none`）。

### 5.5 故障注入引擎、事件日志与自愈责任边界（R-P1-07 / P2）

1. **故障策略与事件日志**：保留 §4.2 的 `kernelLog` 三态配置（`disabled | simulated | host` + `hostWriteAuthorized: false`）。每个故障状态变更写入有界环形 `FaultEvent` 日志（默认保留最近 1000 条或 24 小时，带单调 `Sequence`、`AgentEpoch`、`Revision`、`FaultID`、`Action`），支持多订阅方独立游标消费、断线按 `Sequence` 补发，以及明确去重与重复注入间隔语义（清除后再注入相同故障生成新 `FaultID` 与 `Sequence`）。
2. **故障传播矩阵与 `device_lost` vs `device_bus_absent` 区分**：
   - **`device_lost`**：物理/逻辑 Device ID 仍保留在列表内但状态转为 `Unhealthy`，`Node.Status.Capacity` 不变、`Allocatable` 扣减；
   - **`device_bus_absent`**：从 PCI sysfs 与设备列表中移除该 Device ID，`Node.Status.Capacity` 与 `Allocatable` 均可能下降；
   - **NVIDIA Xid 细分**：Xid 48（不可纠正双比特 ECC）、Xid 63（页退休/行重映射事件）、Xid 94（**Contained Error**，代表故障遏制结果而非简单等同于 ECC 类型）分别建模；
   - **昇腾 ECC**：`0x80E01801` 对应内存双比特故障（精确到目标板型 HBM 的适用范围在证据索引中绑定具体 CANN/MindCluster 手册版本）；`0x80C98008` 保持 `[D]` 级待取证；
   - **分层验收（替代“同步移除”歧义）**：故障注入后按以下层级分别验收收敛——`Agent 内存立即拒绝该卡新分配 → L1 DP 目标 <1s 推送 ListAndWatch → HAMi 节点注册在刷新窗口内剔除 → kubelet 按状态上报周期扣减 Allocatable → Scheduler 缓存刷新后避开故障卡 → 已运行 Pod 保留在 UnavailableAllocatedQuota 中，由外部自愈控制器决策隔离/驱逐，再由 Deployment/Job 重建`。

```mermaid
sequenceDiagram
    participant Test as 自动化测试 / kmockctl
    participant Agent as kmockgpu-agent (Fault + Ledger)
    participant DP as Device Plugin (L1 或 原生)
    participant K8s as kubelet & API Server
    participant Exp as Exporter / Fault Detector
    participant Heal as 外部自愈控制器 (NVSentinel / MindCluster)
    participant WLC as Workload Controller & Scheduler

    Test->>Agent: 注入故障 (deviceUID, type=device_lost, rev=N)
    Agent->>Agent: 原子更新 State & FaultEvent(seq=K); 立即本地阻断新分配
    Agent-->>DP: 事件驱动通知 Unhealthy + 重算 AvailableHealthyQuota
    Agent-->>Exp: 更新故障指标 / 写入 simulated 故障日志通道
    DP->>K8s: ListAndWatch 上报 Unhealthy (目标 <1s)
    K8s->>K8s: 按上报周期扣减 Allocatable (Capacity 不变; 阻断新调度)
    Note over K8s,WLC: 已运行 Pod 保留在 UnavailableAllocatedQuota，不会自动重调度
    Exp->>Heal: 上报指标/故障事件
    Heal->>K8s: 执行节点 Cordon / 隔离 / 驱逐受影响 Pod
    K8s->>WLC: Pod 终止触发重建并释放 AllocationSet
    WLC->>K8s: Scheduler 为新 Pod 选择健康节点与健康卡
```

### 5.6 证据驱动采集与保真回归工作流：`kmock-capture`（P2-06）

参考 Mokka `mokka-capture`，建立四步真机取证流水线（Phase 0 先落地手工脚本取证与最小样本校准，Phase 3 演进为自动化回归平台）：
1. **`collect`**：在真实有卡节点执行只读采集（`lspci -vvnn`、`/sys/bus/pci`、`lsmod`、`/dev` 列表、`nm -D` 管理库符号表、`*-smi` 输出、HAMi 注解与 Exporter `/metrics`）；
2. **`scrub`**：关系保持脱敏（保留 PCI/NUMA/互联拓扑关联，匿名化序列号、UUID、主机名、IP/MAC）；
3. **`generate`**：生成带字段来源注释的 `MockNodeProfile` 与 Golden 样本；
4. **`diff`**：在 CI 中对比 `kmockgpu` 节点输出与脱敏真机 Golden 样本，按结构性偏差自动分类回归原因。

---

## 6. 权限安全模型、卸载卫生与仓库目录

### 6.1 可实施的 RBAC 与安全边界（R-P0-07 闭环）

纠正旧版“以 `spec.nodeName` 字段选择器作为 RBAC 授权边界”的错误，明确可落地的分层权限方案：

| 组件 / 身份 | Kubernetes RBAC 真实权限（按最小需要） | 节点与本地隔离边界 |
| :--- | :--- | :--- |
| **`kmockgpu-agent`（仅 L1-A / 监控模式）** | `nodes` (`get/list/watch/patch`)、`configmaps` (`get/list/watch`)、`events` (`create/patch`) | 客户端查询使用 `spec.nodeName` 降负载（**不作为安全边界**） |
| **`kmockgpu-agent`（启用 L1-B HAMi 分配协议）** | 在上述基础上**必须增加 `pods` (`get/list/watch/patch`)**，用于查找待分配 Pod 并按 HAMi 协议更新分配注解 | **多租户/高安全集群加固**：通过 Kubernetes `ValidatingAdmissionPolicy`（K8s ≥ 1.30）或集中式 `kmockgpu-controller` 代理限制 Agent 仅能 Patch 自身节点与本节点上的 Pod、且仅限 `kmockgpu.io/*` 与受控 HAMi 注解前缀；**本地 Kind 单租户测试集群**显式记录为节点级信任环境 |
| **管理/监控 Pod（`ManagementView`）** | 按原生组件自身所需 RBAC | 仅允许匹配集群级配置白名单 `(Namespace, ServiceAccount, LabelSelector)` 的 Pod 挂载 `/run/kmockgpu/management/` |
| **普通业务测试 Pod（`AllocationView` / `EmptyView`）** | 无需任何额外 RBAC | 仅挂载只读的自身 `allocations/<set-uid>/` 目录或 `EmptyView`；严禁接触 `admin/`、`management/` 及全节点可写配置 |

### 6.2 优雅卸载与异常恢复（R-P1-08）

- 正常卸载 DaemonSet 时执行独立超时 Context 的 `Revoke → Discard`：撤销 Device Plugin Socket、清理 NFD 特征文件、CDI Spec、以及带有 kmockgpu 管理标记的 Node Labels/Annotations（不误删外部组件标签）；
- 强制 `SIGKILL`、节点离线或 kubelet 延迟清理遗留状态时：Agent 重启读取持久化 Ledger 与状态记录执行补偿清理；存在活动分配的节点卸载时，默认在日志/事件中显式告警残留分配，避免静默丢失状态。

### 6.3 仓库目录规划

```text
kmockgpu/
├── api/v1alpha1/                  # Profile / OwnershipPlan / FaultPolicy Schema + 严格校验
├── cmd/
│   ├── kmockgpu-agent/            # 节点 DaemonSet (Reconciler + Inventory + Ledger + Fault + L1 + UDS)
│   ├── kmockgpu-nri/              # 容器运行时 NRI 注入 Sidecar
│   ├── kmockgpu-procfs-hook/      # 静态安全 OCI Hook (/proc/driver)
│   ├── kmockctl/                  # 运行时控制、故障注入、doctor / explain / diff
│   ├── kmock-smi/                 # 多厂商内置 CLI (argv[0] -> nvidia/npu/mx/xpu-smi)
│   └── kmock-capture/             # 真机采集、脱敏与 Golden Diff 工具
├── pkg/
│   ├── model/                     # DeviceIdentity / ResourceUnit / Endpoint / 规范单位 / ImmutableView
│   ├── ownership/                 # Resource-Level OwnershipPlan 与 Fail-Closed 冲突校验器
│   ├── ledger/                    # Observation 解析、WAL 持久化、AllocationSet、多资源事务协调器
│   ├── fault/                     # Fault Engine、有界 FaultEvent 日志与投影规则
│   ├── state/                     # Versioned State、overrides(.lock)、目录隔离 UDS + Snapshot
│   ├── agent/                     # Reconciler + Per-Surface Revision/重试/防倒退/补偿状态板
│   ├── l1/                        # Lifecycle-Aware DP、最坏态 proto.Size() 预算、Unified Exporter
│   ├── sysfs/                     # 节点级统一合并渲染器 + KernelNumberAllocator
│   ├── inject/                    # NRI 决策引擎、CDI 生成器、doctor 节点能力探测器
│   └── vendors/                   # 按能力接口拆分的厂商实现 + 版本化 HAMiCodec
├── shims/
│   ├── common/                    # libkmock_client.a (父目录重连/fork安全/回调回收/快照降级)
│   ├── libmockfs/                 # 通用可配置前缀 LD_PRELOAD 拦截库
│   └── vendors/{ascend,metax,kunlun,nvidia}/
├── profiles/                      # 经 Schema 与最坏态消息预算校验的预置 Profile
├── deploy/helm/kmockgpu/          # Helm Chart (最小 RBAC / 可选 ValidatingAdmissionPolicy / 卸载钩子)
├── docs/
│   ├── architecture.md            # 本文档
│   └── vendors/                   # evidence-index.yaml 及四厂商版本化契约文档
└── tests/
    ├── unit/                      # 身份、所有权、账本事务、预算、HAMiCodec、故障逐卡核算单测
    ├── golden/                    # 真实 CLI / Exporter / Annotation Golden Test
    ├── abi/                       # C ABI 校验 (SONAME / 符号 / sizeof / offsetof / dlopen)
    └── e2e/                       # Kind/K3s 自动化验收套件 (P0-T01~T10, E01~E18)
```

---

## 7. 证据优先的分阶段实施路线图

> **排期假设**：以 **3~4 名熟悉 Go / K8s Device Plugin / 容器运行时 / C ABI 的工程师** 为基准；国产卡 L2 严格以真实 SDK/镜像证据就绪作为独立门禁，不与 L1 进度强绑定。四厂商完整 L2 + 原生工具链兼容的现实基线为 **4~6 个月**。
>
> **范围控制（明确延后项，防止过度设计）**：通用资源关系图复杂查询、全厂商统一 C Stub 自动生成平台、全量 CLI Golden 自动生成、完整互联拓扑图动态重算评分、通用分布式补偿框架、跨节点虚拟时钟与大规模 KWOK 数据面均延后至 Phase 2 后期或 Phase 3 按真实需求引入。

### Phase 0：契约取证与核心风险原型验证（建议周期：2~3 周）

> 目标：在正式冻结 Phase 1 MVP 代码架构前，用可运行原型验证全部 10 项高风险前提。

| 门禁编号 | 原型验证项 | 强制退出条件（Exit Criteria） | 优先级 |
| :---: | :--- | :--- | :---: |
| **P0-T01** | **HAMi 多资源分配事务** | 整卡、显存、核心资源在任意 kubelet 调用顺序下，仅产生 1 次权威分配与注解消费 | **最优先** |
| **P0-T02** | **分配中断崩溃恢复** | 在注解消费前后、WAL/Ledger 写入前后强杀 Agent，恢复后无重复扣减与遗留节点锁 | **最优先** |
| **P0-T03** | **同名 Pod 快速重建** | `PodResources` 尚未刷新时，新 Pod（新 `PodUID`）绝不继承旧授权，冲突时进 `Unresolved` | **最优先** |
| **P0-T04** | **Mokka `EmptyView` 硬隔离** | 修改环境变量、配置缺失或重新 `nvmlInit` 后仍返回 0 设备（不回退默认 8 卡） | **最优先** |
| **P0-T05** | **Mokka 共享卡配额隔离** | 两 Pod 共享同一物理 GPU 独立显示配额（确认受限配置 vs 固定版本 `HAMi-core` 路线），管理视图保持完整 | **最优先** |
| **P0-T06** | **Mokka 配置目录写保护** | 业务容器无法修改节点级 `overrides.yaml`、故障状态及其他容器分配 | **最优先** |
| **P0-T07** | **昇腾 `memoryFactor` 端到端换算** | `HAMi v2.10.0` 下整卡、软切、硬切、显式显存与默认显存请求双向换算及最坏态 `proto.Size()` 预算全部一致 | 高 |
| **P0-T08** | **故障卡逐卡计量** | 对空闲卡、已分配卡、共享卡注入故障，健康卡可用额度无重复扣减 | 高 |
| **P0-T09** | **UDS 重启与授权撤销** | Agent `SIGKILL` 后存量容器保持父目录 inode 自动恢复，已撤销分配无法重连 | 高 |
| **P0-T10** | **权限与管理视图授权验证** | 普通业务 Pod、监控 Pod、Agent 与准入策略的允许/拒绝行为符合 §6.1 权限矩阵 | 高 |

同步完成：锁定 Kubernetes / containerd / Kind / K3s / HAMi `v2.10.0` / Mokka 版本与许可证清单，建立 `docs/vendors/evidence-index.yaml` 与国产卡 SDK/镜像/样本取证清单。

### Phase 1：拆分为 1A / 1B / 1C 渐进交付（合计约 8~12 周，1C 可部分并行）

| 子阶段 | 建议周期 | 核心交付内容 | 阶段验收门禁 |
| :--- | :---: | :--- | :--- |
| **Phase 1A：底座与四厂商整卡 L1-A** | 3~4 周 | `DeviceIdentity` / `ResourceUnit` / 规范单位模型、`OwnershipPlan` 冲突校验、Per-Surface Revision 调和器、WAL `Allocation Ledger`、自研 Lifecycle-Aware DP（含最坏态 `proto.Size()` 预算）、**四厂商整卡资源注册与调度**、`kmockctl doctor`、内置基础 `kmock-smi`（先以 Phase 0 手工样本校准）与 `Unified Exporter` | 覆盖 `E02 / E06 / E08 / E09 / E13 / E14 (L1-A) / E17` |
| **Phase 1B：HAMi 分配闭环与故障引擎** | 3~5 周 | **NVIDIA 与昇腾 HAMi `v2.10.0` L1-B/C 完整闭环**（主/从分配事务、WAL 恢复、`AllocationSet` 受限目录视图）；沐曦/昆仑芯建立 L1-B 原型（验收通过前不声明正式支持）；基础 `Fault Engine`（`FaultEvent` 序号日志、逐卡故障计量、默认 `simulated` 故障日志通道） | 覆盖 `E03 / E04 / E05 / E07 / E10 / E12 / E14 (L1-B/C) / E18` |
| **Phase 1C：NVIDIA L2 标杆（可与 1B 后期并行）** | 2~3 周 | 基于 Phase 0 确定的隔离方案，集成固定版本 Mokka 最小运行时交付（不依赖 Phase 2 全厂商 L2 底座），对接真实 `nvidia-device-plugin`、`dcgm-exporter`、`nvidia-smi` 及混部验收 | 覆盖 `E01 / E03 / E04 / E05`（NVIDIA L2 版） |

### Phase 2：国产卡切分闭环、通用 L2 底座与国产卡 L2（按证据就绪独立推进）

- 完成 **沐曦整卡 + sGPU** 与 **昆仑芯整卡 + vXPU** 的 `L1-B/C` 完整闭环；
- 落地 **多厂商通用 L2 硬件契约底座**（节点级统一合并渲染 `pcisysfs` / `kmod` / `/dev/dri` / `chardev` / `sysoverlay` / `procfshook` / 通用 `libmockfs.so` / 多厂商 NRI + CDI）与完整多源 `AllocWatch`；
- **按各厂商 SDK 与镜像证据完备度独立推进 L2**：优先落地昇腾 `libdcmi.so` Thin C Shim 并通过真实 `ascend-device-plugin` / `npu-exporter` 回归；随后按资产就绪分别推进沐曦 `libmxsml.so`、昆仑芯 `libxpuml.so`；
- 完善分层独立故障（`E11`）、CDI 过期保护（`E15`）、K3s 完整兼容边界及外部自愈控制器联合闭环测试，发布**原生消费者兼容版本矩阵**。

### Phase 3：控制面、完整 DRA 与规模化平台（按实际需求推进）

- 落地集群级 CRD 控制器（`MockAcceleratorProfile` / `MockNodePool` / `MockFaultPolicy`）；
- 实现完整 K8s DRA 契约（`ResourceSlice` + `NodePrepareResources` / `NodeUnprepareResources` + CDI 交付 + `E16` 互斥校验）；
- 演进 `kmock-capture` 自动化保真回归平台；评估大规模 API Server/内存/指标基数成本后按需接入 KWOK 分片数据面。

---

## 8. 关键 E2E 验收测试矩阵

| 编号 | 测试场景 | 分层通过条件 | 纳入阶段 |
| :--- | :--- | :--- | :---: |
| **E01** | 同节点混部 NVIDIA L2 + Ascend L1 | 双方资源、Node Annotation、内核表面互不覆盖 | Phase 1C |
| **E02** | 可管理/可观测范围内两插件注册同一 `resourceName` | `OwnershipPlan` 校验在发布前拒绝并明确报错 | Phase 1A |
| **E03** | 两 Pod 共享同一物理卡（HAMi 切分） | 各自容器内可见设备与显存/算力配额严格独立 | Phase 1B / 1C |
| **E04** | 无 GPU 请求 Pod 加载管理库或执行 `*-smi` | 强制返回 0 授权设备（篡改 Env/配置缺失均不扩权） | Phase 1B / 1C |
| **E05** | `kmockgpu-agent` 被 `SIGKILL` 后重启 | 存量容器保持父目录 inode 自动恢复查询；过期快照不扩权；已撤销分配无法重连 | Phase 1B / 1C |
| **E06** | kubelet 重启 | Device Plugin 自动重注册，Ledger 不重复扣减 | Phase 1A |
| **E07** | HAMi 分配期间 Pod 被强制删除或 Agent 中断 | 节点锁、待分配注解与 `AllocationSet` 正确回滚释放 | Phase 1B |
| **E08** | 同名 Pod 删除后立即重建 | 新 Pod（新 `PodUID`）绝不继承旧 Pod 额度 | Phase 1A |
| **E09** | 多容器 Pod 各申请不同卡 | `AllocationSet` 按 `(PodUID, ContainerName)` 精准隔离 | Phase 1A |
| **E10** | 单卡注入 `device_lost`（含已分配卡） | 分层收敛：Agent 立即阻断新分配 → L1 DP <1s 推送 → 健康卡逐卡核算无重复扣减 → kubelet 扣减 `Allocatable`（保留 `Capacity`）→ 调度器避开故障卡 → 存量 Pod 保留交外部自愈处置 | Phase 1B |
| **E11** | 注入 `driver_init_fail`（保持 PCI 正常） | PCI sysfs 正常发现硬件，管理库 `Init()` 返回驱动失败 | Phase 2 |
| **E12** | 注入故障 → 清除 → 再次注入同类故障 | 两次独立 `FaultEvent`（递增 `Sequence`）均可被多订阅方观测 | Phase 1B |
| **E13** | 4×32 GiB、8×80 GiB 高显存节点注册 | 最坏态 `proto.Size()` 预算生效，合法配置不超 4 MiB 上限且换算精准 | Phase 1A |
| **E14** | 未开启 NRI 的 K3s 节点 | L1-A/B/C 按分级通过；尝试启用 L2 时 `doctor` 与启动校验明确拒绝/提示 | Phase 1A / 1B |
| **E15** | CDI 文件缺失或过期 | Fail-Closed，绝不静默扩大设备授权 | Phase 2 |
| **E16** | 同卡池同时配置 DRA 与 Device Plugin | `OwnershipPlan` 校验拒绝重复分配 | Phase 3 |
| **E17** | 卸载 `kmockgpu` DaemonSet | 无残留 Socket、节点扩展资源、受控标签/注解与非预期挂载 | Phase 1A |
| **E18** | 多节点 Kind 故障日志注入 | 默认 `simulated` 模式零污染宿主机内核日志，无跨节点故障误归属 | Phase 1B |

---

## 9. Phase 0 启动前确认事项

1. **目标依赖版本锁定**：确认优先对齐的 **Kubernetes / containerd / Kind 或 K3s / HAMi（建议 `v2.10.0`）** 精确版本号；
2. **国产卡取证资产**：确认当前团队可获取的昇腾（`dcmi_interface_api.h` + 原生镜像）、沐曦（`mxsml.h` + 原生镜像）、昆仑芯（`xpuml.h` + 原生镜像）范围，作为 `docs/vendors/evidence-index.yaml` 初始输入；
3. **Phase 0 启动授权**：确认本 v2.1 方案后，启动 Phase 0 仓库 Go Module 初始化与 `P0-T01 ~ P0-T06` 关键高风险原型验证。
