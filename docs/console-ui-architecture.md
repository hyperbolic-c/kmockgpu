# kmockgpu Console & UI 平台扩展架构设计方案（v1.0）

> **文档定位**：本方案是 [架构设计方案 v2.1](architecture.md) 的控制面与可视化平台扩展设计，在不破坏既有核心模拟引擎（L1 / L2 / HAMi / DRA / 故障引擎 / 最小权限 VAP）的前提下，将 `kmockgpu` 演进为可通过 Web 界面动态编排全集群模拟 GPU/NPU 的完整平台。
>
> **部署基线**：默认采用 **3 类 K8s 工作负载** 承载（**UI 静态资源内嵌于 `kmockgpu-console`**），同时在代码与 Helm 层面保持前后端严格解耦，支持后续按需平滑拆分为独立 UI 实例。

---

## 1. 总体拓扑与核心设计原则

### 1.1 三类 K8s 工作负载拓扑（默认模式）

整个系统在 Kubernetes 集群中由 **3 类实例** 协同构成：

| 序号 | K8s 工作负载 | 形态 | 副本模式 | 核心职责 |
| :---: | :--- | :--- | :--- | :--- |
| **1** | **`kmockgpu-console`**（含内嵌 UI） | `Deployment` + `Service` (+ 可选 `Ingress`) | 1~N 副本（无状态） | 托管前端 SPA 静态页面（`go:embed`）并提供 `/api/v1/*` BFF/控制 API：节点与设备状态聚合查询、4 厂商 GPU 模板与单节点/节点池动态配置、变更预检（Dry-Run/冲突/活动负载校验）、故障演练与遥测覆写入口、鉴权与审计。 |
| **2** | **`kmockgpu-controller`**（已有） | `Deployment` | 1~2 副本（Lease 单活选主） | 集群级声明式调和器：监听 `MockAcceleratorProfile` / `MockNodePool` / `MockFaultPolicy` CRD，执行节点冲突保护与故障定时/清理生命周期管理，渲染并下发每节点 ConfigMap。 |
| **3** | **`kmockgpu-agent`**（已有 + 动态增强） | `DaemonSet`（可按标签限定节点） | 每目标节点 1 个 Pod | 节点级 Mock 核心执行面：支持**空载待机（Idle）**与 **Profile 运行期安全重载**，负责本机 kubelet Device Plugin、HAMi 分配事务、DRA `ResourceSlice`/`NodePrepareResources`、L2 硬件表面与 NRI/CDI 容器隔离、故障引擎与节点状态回传。 |

> [!TIP]
> **未来拆分四实例的平滑演进路径**
> 前端代码位于独立目录 `web/`，仅通过 `/api/v1/*` 与后端通信。默认编译将 `web/dist` 通过 `go:embed` 打入 `kmockgpu-console`；当企业需要前端独立发版或接入统一静态网关时，只需在 Helm 开启 `ui.standalone.enabled=true`，即可将 `web/dist` 打包为独立 Nginx `kmockgpu-ui` Deployment，后端通过 `--ui-mode=disabled` 关闭静态托管，零业务代码改动。

### 1.2 总体架构与控制/数据流

```mermaid
flowchart TB
    USER["用户浏览器 / 自动化平台"]

    subgraph CONSOLE_POD ["1. kmockgpu-console Deployment (无状态, UI 内嵌)"]
        UI["Embedded SPA UI\n(go:embed web/dist -> /*)"]
        AUTH["AuthN / AuthZ & Audit Middleware"]
        API["REST API & SSE Handler\n(/api/v1/*)"]
        PREFLIGHT["Dry-Run 预检引擎\n(Schema / proto.Size / Pool冲突 / 活动Pod检查)"]
        AGG["Informer 状态聚合器\n(Node + Pod + CRD + NodeStatus CM)"]
        UI -->|同源 HTTP/SSE| AUTH --> API
        API --> PREFLIGHT
        API --> AGG
    end

    K8S["Kubernetes API Server (唯一事实来源 SSOT)\nCRDs: MockAcceleratorProfile / MockNodePool / MockFaultPolicy\nConfigMaps: node-profile / node-faults / node-overrides / node-status\nCore: Nodes / Pods"]

    subgraph CTRL_POD ["2. kmockgpu-controller Deployment (Lease 单活选主)"]
        REC["CRD Reconciler\n(Pool 匹配 / Fail-Closed 冲突防护 / 故障过期清理)"]
    end

    subgraph AGENT_DS ["3. kmockgpu-agent DaemonSet (按需部署于目标 Worker 节点)"]
        IDLE["Lifecycle Manager\n(Idle 待机 <-> Active <-> Reloading <-> Blocked)"]
        CORE["核心模拟引擎\n(Inventory / WAL Ledger / FaultEngine / Overrides / L1 / L2 / DRA)"]
        STATUS["Node Status Reporter\n(回写 kmockgpu-node-status-<node>)"]
        IDLE --> CORE --> STATUS
    end

    USER --> UI
    USER --> AUTH
    API -->|CRUD CRDs & Overrides CM| K8S
    AGG -->|Watch Informers| K8S
    K8S -->|Watch CRDs & Nodes| REC
    REC -->|Render Profile & Fault Intents CM| K8S
    K8S -->|Watch Profile / Fault / Overrides CM| IDLE
    STATUS -->|Update Status & Fault Acks CM| K8S
```

### 1.3 四项核心架构原则

1. **Kubernetes API 作为唯一事实来源（SSOT），Console 无状态化**：不引入外部数据库（MySQL/SQLite/Redis）。所有配置均通过 `kmockgpu.io/v1alpha1` CRDs 和受控 ConfigMap 持久化，Console 可随时重启或水平扩展。
2. **严禁 Console 绕过 Controller 或直连节点本地 UDS**：
   - 节点 Profile 只能由 `kmockgpu-console` 写入 CRD → `kmockgpu-controller` 渲染为 `kmockgpu-node-profile-<nodeName>` → `kmockgpu-agent` 消费生效；
   - 故障策略通过 `MockFaultPolicy` CRD 经 Controller 统一做多策略引用计数与过期清理；
   - 不在节点上暴露无认证的 Agent 管理写端口，避免破坏 [architecture.md §6.1](architecture.md) 既有的最小权限与节点隔离边界。
3. **变更安全优先（活动分配 Fail-Closed 保护）**：对正在运行 GPU Pod 的节点修改卡型、卡数、L1/L2 模式或移除配置时，Console 预检阶段和 Agent 执行阶段**双重拦截**，绝不静默破坏存量容器的 `AllocationSet` 或 WAL 账本。
4. **复用既有资产**：直接复用 `api/v1alpha1` 的严格 Schema 校验与 `proto.Size()` 预算检查、`pkg/inject` 的 `DoctorReport` 能力探测结果、`pkg/ownership` 的冲突校验器与单镜像多二进制构建体系。

---

## 2. 现有组件动态闭环改造（补齐核心缺口）

在接入 UI 与 Console 前，需在现有 `kmockgpu-agent` 与 `kmockgpu-controller` 上补齐 **4 项增量能力**，使“页面修改配置 → 目标节点实时生效 → 页面实时可观测”形成闭环。

### 2.1 `kmockgpu-agent`：Idle 待机态与 Profile 运行期热重载

#### 现状问题
在现有 [cmd/kmockgpu-agent/main.go](../cmd/kmockgpu-agent/main.go) 中，`--controller-managed=true` 启动时仅调用一次 `LoadProfileFromControllerConfigMap`，若节点暂无配置会等待 `--profile-wait` 后退出，且运行期间未监听 Profile ConfigMap 变化。

#### 改造设计
引入 `AgentLifecycleManager` 封装 `NodeAgent` 生命周期，新增 `--allow-idle=true`（在 `--controller-managed=true` 下默认开启）：

```mermaid
stateDiagram-v2
    [*] --> Idle: 启动时本节点无 Profile CM\n(0 GPU, 持续上报 Doctor 能力)
    [*] --> Active: 启动时存在合法 Profile CM

    Idle --> Active: Watch 到新建 Profile CM\n校验通过 -> 启动 NodeAgent
    Idle --> Error: Profile CM 校验失败\n(保持 0 GPU, 上报错误原因)

    Active --> Reloading: Profile Hash 变更\n且本节点活动 AllocationSet == 0
    Active --> Blocked: Profile Hash 变更或 CM 被删除\n但存在未释放 AllocationSet
    Active --> Idle: Profile CM 被删除\n且活动 AllocationSet == 0 (执行 Revoke->Discard)

    Blocked --> Reloading: 存量 GPU Pod 全部终止/释放\n自动触发待执行变更
    Blocked --> Active: 用户撤回变更\n(目标 Hash 回到当前已生效 Hash)

    Reloading --> Active: Revoke(旧) -> Rebuild(新) -> Start(新) 成功
    Reloading --> Error: 新 Profile 校验/启动失败\n(保持安全停机态并上报错误)

    Error --> Active: 修复 Profile CM 后自动重试成功
    Error --> Idle: Profile CM 被删除
```

#### 关键工程约束
- **配置版本标识**：`kmockgpu-controller` 在生成 `kmockgpu-node-profile-<nodeName>` 时写入注解 `kmockgpu.io/profile-hash: <sha256(profile.yaml)>`；Agent 监听该 ConfigMap（使用单对象 `fieldSelector=metadata.name=kmockgpu-node-profile-<nodeName>` 的 Watch，避免全命名空间拉取），仅当 Hash 变化时触发调和。
- **活动分配判定（Fail-Closed）**：切换或卸载前，同时检查内存 `NodeAgent.allocSets`、持久化 `ledger.wal` 未终结记录与 `ownership-checkpoint.json`。只要存在任一处于 `Reserved / Allocating / Bound / Running` 状态的 `AllocationSet`，立即转入 `Blocked` 状态：
  - 继续维持当前已生效的 GPU 服务不中断；
  - 将阻塞原因与占用 Pod 列表（`namespace/podName/containerName/devices`）写入节点状态回报给 UI；
  - 一旦这些 Pod 被删除/排空，释放回调自动唤醒调和，无需人工重启 Agent。
- **优雅重载顺序（复用 E17 逻辑）**：执行 `Revoke -> Discard` 清理旧的 Device Plugin Socket、DRA `ResourceSlice`、旧 CDI Spec、旧受控 Node Labels/Annotations，随后以新 Profile 初始化新 `NodeAgent` 并按依赖顺序重新发布（不中断外层 HTTP `/metrics`、`/healthz` 与 Watch 主循环）。
- **无配置节点仍运行 `doctor` 探测**：即便处于 `Idle` 态，Agent 启动及周期性运行 `inject.RunDoctor()` 与外部插件发现，把该节点是否支持 NRI、containerd 版本、Mount API、现有外部 GPU 插件冲突信息上报给 Console，供 UI 在配置前做能力门禁提示（例如未启用 NRI 的 K3s 节点，UI 自动灰置 L2 选项并给出原因）。

### 2.2 节点实时状态回传通道：`kmockgpu-node-status-<nodeName>`

为解决 Console Pod 无法跨节点访问本地 `/run/kmockgpu/admin/control.sock` 的问题，同时避免在每个 Worker 节点上暴露新的写管理端口，采用 **声明式 per-node Status ConfigMap** 作为跨节点状态通道：

- **命名**：`<namespace>/kmockgpu-node-status-<nodeName>`
- **标签**：
  - `kmockgpu.io/managed-by: kmockgpu-agent`
  - `kmockgpu.io/resource-kind: node-status`
  - `kmockgpu.io/target-node: <nodeName>`
  - `kmockgpu.io/release: <releaseName>`
- **数据结构（`data["status.json"]`）**：

```json
{
  "schemaVersion": "v1alpha1",
  "nodeName": "worker-1",
  "phase": "Active",
  "agentVersion": "v0.2.0",
  "agentEpoch": 3,
  "revision": 18,
  "appliedProfileName": "console-node-worker-1",
  "appliedProfileHash": "sha256:9f86d0...",
  "desiredProfileHash": "sha256:9f86d0...",
  "blockedReason": "",
  "blockingPods": [],
  "lastError": "",
  "updatedAt": "2026-12-23T13:20:00Z",
  "capabilities": {
    "nriAvailable": false,
    "containerdVersion": "2.4.3",
    "mountAPISupported": true,
    "draEnabled": true,
    "l2Supported": false,
    "l2RejectReason": "NRI socket /var/run/nri/nri.sock not found",
    "observedExternalPlugins": []
  },
  "groups": [
    {
      "name": "nvidia-a100-pool",
      "vendor": "nvidia",
      "model": "NVIDIA-A100-SXM4-80GB",
      "fidelity": "l1",
      "allocationEngine": "device-plugin",
      "hamiEnabled": true,
      "count": 4,
      "healthyCount": 3
    }
  ],
  "devices": [
    {
      "uid": "dev-a1b2c3d4",
      "groupName": "nvidia-a100-pool",
      "vendor": "nvidia",
      "model": "NVIDIA-A100-SXM4-80GB",
      "slotKey": "card-0",
      "logicalIndex": 0,
      "effectiveBDF": "0000:01:00.0",
      "numaNode": 0,
      "healthy": true,
      "busPresent": true,
      "physicalMemoryBytes": 85899345920,
      "allocatedMemoryBytes": 21474836480,
      "availableMemoryBytes": 64424509440,
      "computeBasisPoints": 10000,
      "allocatedComputeBP": 2500,
      "temperatureMilliC": 42000,
      "powerUsageMilliWatts": 125000,
      "activeFaults": [],
      "hasOverride": false
    }
  ],
  "allocations": [
    {
      "setUID": "set-998877",
      "podUID": "1234-5678",
      "namespace": "default",
      "podName": "train-job-0",
      "containerName": "trainer",
      "phase": "Running",
      "entries": [
        {
          "deviceUID": "dev-a1b2c3d4",
          "resourceName": "nvidia.com/gpu",
          "memoryBytes": 21474836480,
          "computeBasisPoints": 2500
        }
      ]
    }
  ],
  "surfaceBoard": [
    { "surface": "l1-device-plugin", "desiredRevision": 18, "observedRevision": 18, "status": "Synced" }
  ]
}
```

- **写放大防护**：
  - 状态仅在核心事件触发（Phase 变化、Profile 切换、分配增删、故障变更、覆写变更）时进行防抖合并（最小 1s 合并窗口）写入；
  - 周期心跳保活仅刷新 `heartbeatAt`（默认 30s），当 `status.json` 语义哈希未变化且未到心跳间隔时**跳过写入**，保证 100 节点稳态写入 QPS < 3.5。
- **卸载清理**：Agent 优雅退出（`Revoke -> Discard`）时自动删除自身 `kmockgpu-node-status-<nodeName>`。

### 2.3 遥测覆写声明式通道：`kmockgpu-node-overrides-<nodeName>`

为了支持在 UI 上直接调整某张模拟卡的温度、功耗、显存使用量、算力利用率（带 TTL，优先于合成遥测，符合 [architecture.md §4.4](architecture.md)）：

- **写入方**：`kmockgpu-console` 创建/更新 `<namespace>/kmockgpu-node-overrides-<nodeName>`（`data["overrides.json"]`），结构直接复用 `pkg/state.DeviceTelemetryOverride`。
- **消费方**：`kmockgpu-agent` 在同步循环中读取该 ConfigMap，按 `operationID` 幂等同步至本地 `OverridesStore` 并调用 `Publish()`；同时将已生效的覆写摘要写入 `kmockgpu-node-status-<nodeName>`。
- **冲突保护**：只同步 `source == "console"` 的覆写条目，不覆盖本机 `kmockctl` 手动写入的其他设备覆写。

### 2.4 `kmockgpu-controller` 增量增强

- 渲染 `kmockgpu-node-profile-<nodeName>` 时自动注入注解：
  - `kmockgpu.io/profile-hash`（规范化 YAML 的 SHA-256）；
  - `kmockgpu.io/source-pool` 与 `kmockgpu.io/source-profile`。
- 在卸载或 `cleanupOnExit` 场景中与 Helm `pre-delete` Hook 协同，确保清理残留的 `node-overrides` 和 `node-status` ConfigMap。

---

## 3. `kmockgpu-console` 详细设计（后端 API + 内嵌 UI）

### 3.1 单节点配置 vs 节点池配置的统一模型

UI 需要同时满足两类常见操作习惯：
1. **单节点快捷配置**（“我要让 `worker-2` 模拟 4 张昇腾 910B4”）；
2. **节点池批量配置**（“所有带 `role=ai-test` 标签的节点统一模拟 8 张 A100”）。

二者在底层统一映射为既有 CRD，无需新增第四类 CRD：

| UI 操作模式 | 底层生成的 CRD 资源 | 命名与所有权标记 | 冲突处理规则 |
| :--- | :--- | :--- | :--- |
| **节点池模式** | 用户命名的 `MockNodePool` + 引用的 `MockAcceleratorProfile` | `labels["kmockgpu.io/managed-by"]: "kmockgpu-console"`（或 `external` 只读展示外部 kubectl 创建的资源） | Console 预检计算全部活跃 Pool 的 `MatchesNode` 交集，若存在重叠节点直接返回 `409 Conflict` 并标出冲突节点和对方 Pool |
| **单节点快捷配置** | 自动管理的 1:1 `MockNodePool`（`spec.nodeSelector: {"kubernetes.io/hostname": "<nodeName>"}`）+ 复用已有 Profile 或自动生成专属 `MockAcceleratorProfile` | Pool 名：`node-<sanitized-nodeName>`<br>`labels["kmockgpu.io/binding-mode"]: "per-node"`<br>`labels["kmockgpu.io/target-node"]: "<nodeName>"` | 若该节点当前已被某个多节点 `MockNodePool` 命中，预检阻断并提示用户：“该节点归属于节点池 `xxx`，请修改该节点池或先移出节点标签后再单独配置” |

> [!IMPORTANT]
> **对外部 `kubectl` 创建 CRD 的兼容性**
> Console 完整读取集群中所有 `kmockgpu.io/v1alpha1` CRD。对于非 Console 创建的 CRD（无 `kmockgpu.io/managed-by: kmockgpu-console` 标签），UI 明确标识为「外部管理（GitOps / kubectl）」，默认只读展示，允许用户在明确确认后接管编辑，避免误覆盖外部自动化流水线配置。

### 3.2 内置 4 厂商 GPU/NPU 规格预设目录（Preset Catalog）

为降低用户手写复杂 `OwnershipPlan`、`memoryFactor` 和 HAMi 配置的门槛，Console 内置经校验的预设目录（源码位于 `pkg/console/presets/`，并在单元测试中全量跑过 `MockNodeProfile.Validate()` 与最坏态 `proto.Size()` 校验）：

| 预设 ID | 厂商 | 型号 | 单卡显存 | 默认支持模式 | 自动生成的安全参数说明 |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `nvidia-a100-40g` | NVIDIA | `NVIDIA-A100-SXM4-40GB` | 40 GiB | L1-A / HAMi / DRA / L2 | `nvidia.com/gpu`；HAMi `v2.11.1` 默认安全因子 |
| `nvidia-a100-80g` | NVIDIA | `NVIDIA-A100-SXM4-80GB` | 80 GiB | L1-A / HAMi / DRA / L2 | 高显存自动校验 `memoryFactor` 防超 4 MiB 上限 |
| `nvidia-h100-80g` | NVIDIA | `NVIDIA-H100-80GB-HBM3` | 80 GiB | L1-A / HAMi / DRA / L2 | 对齐 Mokka PCI ID `0x2330` |
| `nvidia-l40s-48g` | NVIDIA | `NVIDIA-L40S` | 48 GiB | L1-A / HAMi / DRA / L2 | 对齐 Mokka PCI ID `0x26b9` |
| `ascend-910b4-32g` | 华为昇腾 | `Ascend910B4` | 32 GiB | L1-A / HAMi 软切 / HAMi 模板 / DRA / L2 | 自动按卡数计算合法 `memoryFactor`（如 4 卡设 `factor=2`）并附带 `vir05_1c_8g` / `vir10_3c_16g` 模板 |
| `metax-c500-64g` | 沐曦 | `MetaX-C500` | 64 GiB | L1-A 整卡 / HAMi sGPU / DRA | L2 标注 `experimental / schema-gated`（Grade D） |
| `kunlun-r200-32g` | 百度昆仑芯 | `KunlunXin-R200` | 32 GiB | L1-A 整卡 / HAMi vXPU / DRA | L2 标注 `experimental / schema-gated`（Grade D） |

用户在 UI 上选择预设后，只需调整 **卡数（1~16 等）、分配模式（整卡 / HAMi 切分 / DRA）、保真度（L1 / L2）与同节点多厂商混部组合**，Console 后端自动编译出完整且通过校验的 `MockAcceleratorProfile` Spec（同时也支持展开高级 YAML 编辑器直接微调）。

### 3.3 变更预检引擎（Preflight / Dry-Run）

任何写操作（单节点配置、修改 Profile、修改 NodePool）都经过统一的 **5 步预检引擎**（可通过 `?dryRun=true` 供 UI 实时调用）：

1. **Schema 与严格字段校验**：调用 `api/v1alpha1.Validate()` 拦截非法参数、保留 DRA 属性、非法 `kernelLog.mode=host`；
2. **最坏态 `proto.Size()` 预算检查**：调用 `pkg/l1` 预算校验器，当高显存 + 高卡数 + `memoryFactor=1` 超过 4 MiB gRPC 限制时，返回精确超限字节数和推荐 `memoryFactor`；
3. **节点池重叠冲突检测**：模拟计算全部 `MockNodePool` 对集群节点的匹配结果，拦截重叠节点；
4. **目标节点能力与外部插件兼容检测**：对照各目标节点 `kmockgpu-node-status-<node>` 中的 `capabilities`（`DoctorReport`）与 `observedExternalPlugins`：
   - 请求 `fidelity=l2` 但节点 `nriAvailable=false` → 明确阻断并提示原因；
   - 目标资源名与节点上已观测到的外部真实设备插件冲突 → 明确阻断（对齐 `E02`）；
5. **活动分配负载检测**：若变更涉及已有活动 `AllocationSet` 的节点，返回受影响 Pod 列表与 `requiresDrain: true`，阻止直接覆盖。

### 3.4 REST API 与 SSE 接口规范

所有 API 统一挂载在 `/api/v1` 前缀下，返回标准 JSON Envelope（`{ "data": ..., "meta": ... }` 或 `{ "error": { "code": "...", "message": "...", "details": ... } }`）：

| 分组 | 方法与路径 | 说明 |
| :--- | :--- | :--- |
| **系统与健康** | `GET /healthz`, `GET /readyz` | Liveness / Readiness（Ready 门控于 Informer 缓存同步完成） |
| | `GET /api/v1/system/info` | 返回 Console 版本、集群 K8s 版本、Controller 健康态、已启用特性（DRA/HAMi/Auth 模式/Drain 开关） |
| **集群总览** | `GET /api/v1/overview` | 集群节点统计、各厂商模拟卡总量/健康量/已分配量、活跃故障数、阻断节点数 |
| **节点控制** | `GET /api/v1/nodes` | 节点列表（合并 K8s Node 元数据 + Agent `status.json` + 归属 Pool） |
| | `GET /api/v1/nodes/{nodeName}` | 单节点详情（能力探测、卡组、逐卡状态、Pod 占用明细、Surface 同步状态板、当前故障与覆写） |
| | `PUT /api/v1/nodes/{nodeName}/gpu-config` | 单节点快捷配置/更新 GPU（支持 `?dryRun=true` 预检）；支持按预设或引用已有 Profile |
| | `DELETE /api/v1/nodes/{nodeName}/gpu-config` | 移除单节点 GPU 配置使节点回归 `Idle`（存在活动 Pod 时返回 `409` + 占用列表） |
| | `POST /api/v1/nodes/{nodeName}/drain-mock-pods` | （可选开关，默认关闭）仅驱逐占用该节点 Mock GPU 资源的 Pod，配合二次确认使用 |
| **模板与预设** | `GET /api/v1/catalog/presets` | 获取内置 4 厂商 GPU/NPU 预设清单 |
| | `GET/POST /api/v1/profiles` | 查询 / 创建 `MockAcceleratorProfile` |
| | `GET/PUT/DELETE /api/v1/profiles/{name}` | 查询 / 更新 / 删除 `MockAcceleratorProfile`（删除前检查是否被 `MockNodePool` 引用） |
| | `POST /api/v1/profiles/validate` | 在线校验 Profile（支持表单 JSON 或原始 YAML），返回错误明细与最坏态 `proto.Size()` |
| **节点池** | `GET/POST /api/v1/node-pools` | 查询 / 创建 `MockNodePool` |
| | `GET/PUT/DELETE /api/v1/node-pools/{name}` | 查询 / 更新 / 删除 `MockNodePool`（支持切换 `paused: true/false`） |
| | `POST /api/v1/node-pools/preview` | 根据给定 `nodeSelector` 实时预览匹配节点与潜在冲突 |
| **故障演练** | `GET/POST /api/v1/fault-policies` | 查询 / 创建 `MockFaultPolicy`（支持快捷对指定节点/单卡注入故障与设置 `duration`） |
| | `GET/PUT/DELETE /api/v1/fault-policies/{name}` | 查询 / 更新（如 `enabled: false` 或 `action: clear`）/ 删除故障策略 |
| **遥测覆写** | `PUT /api/v1/nodes/{nodeName}/devices/{deviceUID}/override` | 设置单卡温度/功耗/显存/算力覆写及 TTL |
| | `DELETE /api/v1/nodes/{nodeName}/devices/{deviceUID}/override` | 清除单卡人工遥测覆写，恢复合成遥测 |
| **实时推送** | `GET /api/v1/events/stream` | SSE 事件流：推送 `node.status.updated`、`profile.changed`、`pool.changed`、`fault.changed` |

### 3.5 前端 UI 信息架构与嵌入机制

#### 技术栈与嵌入方式
- **技术栈（已确认）**：`React 18` + `TypeScript` + `Vite` + `Ant Design` + `Monaco/CodeMirror`（高级 YAML 预览与编辑）+ `TanStack Query`。
- **Go 内嵌方案**：
  - `pkg/console/ui/embed.go` 使用构建标签 `//go:build embed_ui` 嵌入 `dist/*`（无此标签时使用占位降级页，保证 `go test ./...` 与纯后端开发无需先装 Node.js）；
  - 后端路由优先匹配 `/api/*`、`/healthz`、`/readyz`、`/metrics`，其余 `GET` 请求命中静态资源或回退到 `index.html`（支持 SPA 前端路由）；
  - 静态资源 `assets/*` 设置长期强缓存（`Cache-Control: public, max-age=31536000, immutable`），`index.html` 设置 `no-cache`；
  - 动态提供 `/ui-config.json`（暴露 `authMode`、`clusterName`、`features` 等运行时配置），避免重新构建前端镜像。

#### 五大核心页面与交互设计

1. **总览大盘（Overview）**
   - 顶栏指标卡：集群节点总数 / 已启用 Mock 节点 / 空载待机节点 / 阻断或异常节点；
   - 多厂商异构算力分布条：NVIDIA / 昇腾 / 沐曦 / 昆仑芯的模拟卡总量、健康量与已分配占比；
   - 活跃故障与最近变更事件时间线。

2. **节点管理（Nodes — 核心操作主入口）**
   - 节点表格：展示节点名、Agent 状态徽标（`Active` / `Idle` / `Reloading` / `Blocked` / `Offline`）、能力标签（`L1` / `HAMi` / `DRA` / `L2`）、当前模拟卡摘要（如 `4× A100-80G + 2× Ascend910B4`）、健康/占用比、归属来源（单节点定制 / 节点池名）；
   - **「配置 GPU」抽屉（可视化向导 + 实时预检）**：
     - 选择模式：`快速配置（选厂商/预设卡型/卡数/调度模式）`、`绑定已有 Profile` 或 `高级 YAML`；
     - 支持在单节点添加多个 `acceleratorGroups`（一键构造异构混部节点）；
     - 提交前自动触发 `?dryRun=true`，直观展示预检清单（Schema ✅ / 消息预算 `1.42 MiB / 3.00 MiB` ✅ / 节点能力匹配 ✅ / 活动 Pod 冲突检查 ✅）；
     - 确认后底部展示实时收敛进度（`CRD 已更新 → Controller 已下发 → Agent 已同步 Rev N → kubelet Allocatable 已更新`）。
   - **节点详情页**：
     - 卡片式展示每张模拟卡的实时状态（SlotKey、BDF、NUMA、显存与算力占用条、当前故障徽标、温度/功耗）；
     - 点击单卡可直接弹出 **「注入故障」**（如 `device_lost`、`ecc_double_bit`、`driver_init_fail`）与 **「遥测覆写」**（滑块调温度/功耗/显存占用 + TTL）；
     - 下方展示该节点上所有占用 Mock GPU 的 Pod/Container 列表及每容器隔离配额。

3. **加速卡模板库（Profiles）**
   - 展示内置预设模板（可一键克隆）与集群中所有 `MockAcceleratorProfile`；
   - 表单 + YAML 双栏同步编辑，实时反馈 `proto.Size()` 预算评估与校验错误。

4. **节点池管理（Node Pools）**
   - 管理 `MockNodePool`：配置 `nodeSelector` 时实时调用 `/api/v1/node-pools/preview` 预览命中节点与冲突高亮；
   - 支持一键「暂停/恢复调和（`paused`）」，且保留存量节点配置不丢失。

5. **故障演练中心（Fault Lab）**
   - 集中管理所有 `MockFaultPolicy`：支持按节点/厂商/卡槽筛选目标、配置自动过期时长 `duration`、实时观测 `Pending / Active / Expired / Cleared` 阶段与 Agent `acks.json` 确认序号。

---

## 4. 安全模型、RBAC 与准入策略（VAP）

### 4.1 三组件最小权限 RBAC 矩阵

严格隔离 `kmockgpu-console`、`kmockgpu-controller`、`kmockgpu-agent` 三个 ServiceAccount 的权限：

| ServiceAccount | 集群级权限 (`ClusterRole`) | 命名空间级权限 (`Role`, 限定部署 NS) | 明确禁止项 |
| :--- | :--- | :--- | :--- |
| **`kmockgpu-console`** | • `kmockgpu.io`: `mockacceleratorprofiles`, `mocknodepools`, `mockfaultpolicies` (`get/list/watch/create/update/patch/delete`)<br>• `""`: `nodes`, `pods` (`get/list/watch`)<br>• *(可选, 默认关闭)* `""`: `pods/eviction` (`create`) | • `configmaps`: `get/list/watch`（读取 `node-status`/`node-faults`/`node-profile`）<br>• `configmaps`: `create/update/patch/delete`（**仅限 `kmockgpu-node-overrides-*`**，由 VAP 强制约束） | **禁止**修改 `nodes`/`pods` 元数据；**禁止**直接写 `kmockgpu-node-profile-*`（防止绕过 Controller）；**禁止**写 `kmockgpu-node-status-*` |
| **`kmockgpu-controller`** | 维持现状（只读 3 类 CRD + 写 `status` + 只读 `nodes`） | 维持现状（管理 `node-profile-*`/`node-faults-*`/Checkpoint ConfigMap + Lease） | 禁止修改 CRD `spec`；禁止修改 `nodes`/`pods` |
| **`kmockgpu-agent`** | 维持现状（`nodes` patch + 可选 L1-B `pods` patch + 可选 DRA `resourceslices`） | • `configmaps`: `get/list/watch/create/update/delete`（**由 VAP 强约束仅限自身节点**） | 禁止修改任何其他节点的 ConfigMap、Node、Pod |

### 4.2 `ValidatingAdmissionPolicy`（VAP）增量约束

扩展现有 [validating-admission-policy.yaml](../deploy/helm/kmockgpu/templates/validating-admission-policy.yaml)，新增两条节点绑定与资源前缀强护栏：

1. **Agent ConfigMap 作用域扩展（`kmockgpu-agent-configmap-scope`）**：
   - `kmockgpu-node-faults-<nodeName>`：保持既有规则，仅允许 `UPDATE` `data["acks.json"]`；
   - `kmockgpu-node-status-<nodeName>`：新增允许该节点 Agent `CREATE/UPDATE/DELETE` 自身节点的 Status ConfigMap，且强制 `metadata.name == 'kmockgpu-node-status-' + nodeName`、只允许写 `data["status.json"]`；
   - `kmockgpu-node-profile-<nodeName>` 与 `kmockgpu-node-overrides-<nodeName>`：仅允许 Agent 只读，拒绝任何写操作。
2. **Console ConfigMap 作用域约束（`kmockgpu-console-configmap-scope`）**：
   - 限制 `system:serviceaccount:<ns>:kmockgpu-console` 只能对带有 `kmockgpu-node-overrides-` 前缀且位于部署命名空间内的 ConfigMap 执行 `CREATE/UPDATE/DELETE`，禁止篡改 Controller 管理的 `node-profile-*` / `node-faults-*` / `checkpoint`。

### 4.3 Console 访问认证与防护

- **鉴权模式（`--auth-mode`，一期已确认）**：
  - `token`（**默认安全模式**）：从 Secret 读取静态/轮换 Bearer Token 或管理口令（登录换取 `HttpOnly + SameSite=Strict` 会话 Cookie，API 同时支持 `Authorization: Bearer <token>`），首次 Helm 安装自动生成随机密钥；
  - `none`：仅限本地 Kind / `127.0.0.1` `port-forward` 调试，开启时必须显式传 `--insecure-allow-anonymous=true`（并在 UI 顶部显示醒目警告条）；
  - *(延后项)*：`k8s-tokenreview` 与 `OIDC` 暂不纳入一期范围，后续通过 `pkg/console/auth.go` 扩展接口按需接入。
- **安全头与审计**：所有写请求记录结构化审计日志（操作人、来源 IP、目标资源、Dry-Run 结论、变更前后摘要）；非只读 API 默认校验 `SameSite` Cookie 或 Bearer Token，防止 CSRF。

---

## 5. 代码目录、构建与 Helm 部署设计

### 5.1 仓库目录增量规划

```text
kmockgpu/
├── cmd/
│   ├── kmockgpu-console/            # [新增] Console 入口 (HTTP API + SSE + 内嵌 UI 静态托管)
│   ├── kmockgpu-agent/              # [增强] 支持 --allow-idle、Profile 热重载、Status/Overrides 同步
│   └── kmockgpu-controller/         # [增强] 注入 profile-hash 注解
├── pkg/
│   ├── agent/
│   │   ├── lifecycle.go             # [新增] Idle <-> Active <-> Reloading <-> Blocked 状态机
│   │   ├── status_reporter.go       # [新增] kmockgpu-node-status-<node> 节流上报器
│   │   └── override_sync.go         # [新增] kmockgpu-node-overrides-<node> 同步器
│   └── console/                     # [新增] Console 后端核心包
│       ├── server.go                # HTTP 路由、中间件、优雅退出
│       ├── auth.go                  # token / none 鉴权与审计（预留扩展接口）
│       ├── aggregator.go            # SharedInformer 缓存与全集群状态聚合
│       ├── preflight.go             # 5 步 Dry-Run 预检与冲突检测引擎
│       ├── service_nodes.go         # 单节点快捷配置 & 活动负载检查
│       ├── service_crds.go          # Profile / NodePool / FaultPolicy CRUD
│       ├── service_overrides.go     # 遥测覆写 ConfigMap 管理
│       ├── sse.go                   # 实时事件广播器
│       ├── presets/                 # 内置 4 厂商预设卡型目录 + 校验单测
│       └── ui/                      # go:embed 静态资源封装 (embed.go + fallback.go)
├── web/                             # [新增] 独立前端 SPA 工程 (React + TS + Vite)
│   ├── package.json
│   ├── src/
│   │   ├── api/                     # 强类型 API 客户端 + SSE Hook
│   │   ├── pages/                   # Overview / Nodes / Profiles / NodePools / FaultLab
│   │   └── components/              # GPU 配置向导 / 单卡状态卡 / 预检结果面板 / YAML 编辑器
│   └── dist/                        # 构建产物 (同步至 pkg/console/ui/dist 供 go:embed)
└── deploy/helm/kmockgpu/
    ├── values.yaml                  # [增强] 新增 console / ui / agent.allowIdle 配置段
    └── templates/
        ├── console.yaml             # [新增] Console SA / RBAC / Deployment / Service / Ingress
        ├── ui-standalone.yaml       # [新增] 可选独立 UI Deployment (默认关闭, 供四实例拆分)
        ├── controller.yaml          # [已有] 默认开启以配合 Console
        ├── daemonset.yaml           # [增强] 增加 --allow-idle、nodeSelector 过滤
        └── validating-admission-policy.yaml # [增强] 扩展 Agent Status 与 Console Overrides 规则
```

### 5.2 多阶段 Docker 构建策略

保持项目现有的统一镜像交付体验，同时支持纯后端构建加速与未来独立 UI 镜像拆分：

1. **Stage 1 (`ui-builder`, `node:22-alpine`)**：构建 `web/` 生成 `web/dist`；
2. **Stage 2 (`go-builder`, `golang:1.27-bookworm`)**：复制 `web/dist` 至 `pkg/console/ui/dist`，使用 `go build -tags embed_ui -o /out/kmockgpu-console ./cmd/kmockgpu-console` 编译 Console，并同步编译现有 `kmockgpu-agent` / `kmockgpu-controller` 等二进制与 C Shims；
3. **Stage 3 (`runtime`, `debian:bookworm-slim`)**：打入所有二进制（镜像体积增量仅 ~2~4 MB 的前端 gzip 静态资源），通过不同 `command` 分别运行 `kmockgpu-console`、`kmockgpu-controller`、`kmockgpu-agent`。

### 5.3 Helm `values.yaml` 增量配置与卸载卫生（E17）

```yaml
# 默认三实例拓扑配置
agent:
  allowIdle: true                    # 无配置节点进入 0 GPU 待机态，等待 UI/Controller 下发
  statusHeartbeatInterval: 30s
  nodeSelector: {}                   # 可限定仅在带特定标签的测试节点部署 Agent DaemonSet

controller:
  enabled: true                      # 启用 Console 时默认开启 Controller
  replicas: 1
  syncPeriod: 10s
  healthzPort: 8081

console:
  enabled: true
  replicas: 1
  port: 8080
  authMode: token                    # token | none（一期默认 token，暂不启用 TokenReview/OIDC）
  allowPodDrain: false               # 默认关闭驱逐权限，按需显式开启
  service:
    type: ClusterIP                  # ClusterIP | NodePort
    port: 8080
  ingress:
    enabled: false
    className: ""
    hosts:
      - host: kmockgpu.local
        paths:
          - path: /
            pathType: Prefix

# 预留独立 UI 实例开关（默认 false，使用 Console 内嵌 UI；开启后拆分为四实例拓扑）
ui:
  standalone:
    enabled: false
    replicas: 1
    image:
      repository: ghcr.io/hyperbolic-c/kmockgpu-ui
      tag: v0.2.0
```

**优雅卸载顺序（`pre-delete` Drain 升级）**：
`删除 Console Deployment → 删除 Controller Deployment → 删除 Agent DaemonSet（等待各节点完成 Revoke -> Discard 并清理 node-status-*）→ 清理残留 overrides/faults/profile ConfigMaps`。

---

## 6. 分阶段实施路线与验收门禁（Phase 4）

| 阶段 | 核心交付内容 | 退出验收门禁（Exit Criteria） |
| :--- | :--- | :--- |
| **Phase 4A：Agent 动态闭环底座** | • `AgentLifecycleManager`（`Idle` / `Active` / `Reloading` / `Blocked`）<br>• Profile ConfigMap Watch + `profile-hash` 对比 + 活动分配阻断与自动解阻<br>• `kmockgpu-node-status-<node>` 节流上报与 `kmockgpu-node-overrides-<node>` 同步<br>• Controller `profile-hash` 注解 + VAP 扩展 | **Kind 真集群 E2E**：<br>1. 节点无 Profile 启动进入 `Idle`（0 GPU），上报正确 `capabilities`；<br>2. 创建 `MockNodePool` 后自动切换至 `Active` 并成功调度 GPU Pod；<br>3. Pod 运行期间修改卡数被 `Blocked` 拒绝且不影响存量 Pod；<br>4. 删除 Pod 后自动完成重载至新卡数；删除 Pool 后干净回落 `Idle`。 |
| **Phase 4B：Console 后端 API 与预检引擎** | • `cmd/kmockgpu-console` + `pkg/console` 全部接口与 Informer 聚合器<br>• 4 厂商预设目录 + 5 步 Dry-Run 预检引擎（含重叠 Pool 拦截与 `proto.Size()` 校验）<br>• Auth 中间件（`token` / `none`）+ SSE 推送 + Console VAP | **单元测试 + Kind 集成测试**：<br>1. 全量预设通过严格校验与最坏态预算单测；<br>2. API 预检正确拦截非法配置、超 4 MiB 预算、L2 无 NRI、Pool 冲突及活动 Pod 冲突；<br>3. VAP 实测验证 Console 无法直接篡改 `node-profile-*` 或 `node-status-*`。 |
| **Phase 4C：嵌入式 Web UI 与全链路交付** | • `web/` 五大页面（总览 / 节点管理 / 模板库 / 节点池 / 故障演练）<br>• `go:embed` 嵌入构建 + 多阶段 Dockerfile + Helm 模板与 `pre-delete` 升级 | **端到端演示与 E17 回归**：<br>1. 单命令 `helm install` 拉起 3 类实例，单端口访问完整 UI；<br>2. 全流程操作：空闲节点选配 4×A100 → 调度 Pod 观察占用 → 注入 `device_lost` 观察告警与恢复 → 遥测覆写温度 → 卸载 `helm uninstall` 零残留。 |
