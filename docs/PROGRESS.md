# kmockgpu 实施总进度追踪（PROGRESS）

> **最后更新**：2026-12-23 | **当前基线提交**：`2d724e3`（`main`）
> **架构基线**：[docs/architecture.md](architecture.md)（v2.1）+ [docs/console-ui-architecture.md](console-ui-architecture.md)（v1.0）
> **目标版本基线**：Kubernetes `v1.38.0`（Kind `v0.33.0` / `v1.37.0`、K3s `stable` 禁用 NRI）、containerd `v2.4.3`、HAMi `v2.11.1`、NVIDIA Mokka `12eb12e`
> **最新 CI 验证**：[GitHub Actions Run #51371543937](https://github.com/hyperbolic-c/kmockgpu/actions/runs/51371543937)（**10/10 Job 全绿**）

---

## 1. 分阶段总览

| 阶段 | 核心目标 | 代码与接线 | Codex 评审 | 验证等级 | 详细报告 |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Phase 0** | 版本锁基线、证据索引、`P0-T01 ~ P0-T10` 高风险原型（WAL/锁/Mokka 严格隔离/Ascend `memoryFactor` 最坏态预算/UDS 重启撤销） | ✅ 完成 | ✅ 已融入 v2.1 | `INTEGRATION_PASS` + Mokka `.so` CI 实编 `PASS` | [phase0-report.md](phase0-report.md) |
| **Phase 1A** | `MockNodeProfile` 严格校验、资源级 `OwnershipPlan`、Per-Surface Reconciler、真实 kubelet v1beta1 Device Plugin gRPC、四厂商整卡 L1-A、`kmockctl` / `kmock-smi` / Unified L1 Exporter、Helm + VAP + `pre-delete` Hook | ✅ 完成 | ✅ 14 P0 / 11 P1 全部闭环 | **Kind & K3s 真集群 `E2E_PASS`**（4 厂商注册、Pod 调度与 `Allocate`、VAP、`/metrics`、E17 卸载零残留、K3s `E14` L2 显式拒绝） | [phase1-report.md](phase1-report.md) |
| **Phase 1B** | NVIDIA & Ascend HAMi `v2.11.1` 完整四阶段 Codec、WAL 事务协调器（兼容上游 `<RFC3339>,<ns>,<podName>` 节点锁与单事务主提交）、`FaultEngine` 逐卡故障核算、3 态内核日志（默认 `simulated`）、显式遥测覆写 | ✅ 完成 | ✅ 一轮 + 二轮复审全部 P0/P1 闭环 | **NVIDIA 真实 HAMi `v2.11.1` 调度器 `E2E_PASS`**（Kind 真集群双 Pod 并发 `binpack` 共享同卡 `10GiB+20GiB`、快照与锁释放闭环）；Ascend/MetaX/KunlunXin HAMi `INTEGRATION_PASS` | [phase1-report.md](phase1-report.md) |
| **Phase 1C** | 锁定版 NVIDIA Mokka (`12eb12e`) 最小严格隔离补丁、只读 `EmptyView`/`AllocationView`/`ManagementView`、`kmockgpu-nri` 常驻插件、同节点混部 | ✅ 完成 | ✅ 全部闭环 | `INTEGRATION_PASS` + Mokka `.so` CI 实编 `PASS`（真 containerd NRI L2 `NATIVE_UNVERIFIED`） | [phase1-report.md](phase1-report.md) |
| **Phase 2** | MetaX（整卡 + sGPU）& KunlunXin（整卡 + vXPU）生产级 Codec 与从属资源注册、统一多厂商 L2 硬件渲染、Multi-Source `AllocWatch`、Agent 签名 CDI `E15`、多厂商 NRI、C11 `libkmock_client.a` + Ascend `libdcmi.so`（MindCluster 11 符号）+ `libmockfs.so`、Dockerfile/Helm 生产全接线、`E11` | ✅ 完成 | ✅ **10 P0 / 15 P1 / 6 P2 全部整改并 CI 全绿** | `INTEGRATION_PASS`（C `.so` `dlopen` 实测 + Docker 镜像内 Shim 校验 `PASS`；原生国产卡黑盒组件 `NATIVE_UNVERIFIED`） | [phase2-report.md](phase2-report.md) / [compatibility-matrix.md](compatibility-matrix.md) |
| **Phase 3** | 集群级 CRD 控制器（`MockAcceleratorProfile` / `MockNodePool` / `MockFaultPolicy` + Lease 选主 + 持久化 Checkpoint + Agent 同步 + ConfigMap VAP 边界）、完整 K8s DRA（`ResourceSlice` + `NodePrepareResources`/`NodeUnprepareResources` + 重启恢复 + 请求级隔离 CDI + NRI 消费侧 `E15` + `E16` 互斥）、静态安全 OCI Hook（`cmd/kmockgpu-procfs-hook/`，Linux `>= 5.12` Mount API + `/proc/<pid>/root` 校验）、`kmock-capture` 四步取证与 `kmockctl diff`、KWOK HRW 分片评估 | ✅ 完成 | ✅ **一轮 15 P0 / 23 P1 / 12 P2 + 二轮复审 9 P0 / 关键 P1 全部闭环** | **Kind 真集群 `E2E_PASS`**（CRD 控制器 + DRA `ResourceSlice` + 真 `ResourceClaimTemplate` Pod CDI 注入 + `MockFaultPolicy` `acks.json` & Slice 剔除 + `E16` 共存 + `E17` 零残留卸载）+ Linux `procfs-hook --probe` 静态二进制 `PASS` | [phase3-report.md](phase3-report.md) / [phase3-kwok-evaluation.md](phase3-kwok-evaluation.md) |
| **Phase 4** | 三实例可视化管控平台扩展（[console-ui-architecture.md](console-ui-architecture.md)）：`kmockgpu-agent` 动态 `Idle/Active/Reloading/Blocked/Error` 生命周期 + 节点状态节流回传 + 声明式遥测覆写同步 + `kmockgpu-console` API（4 厂商预设、5 步 Dry-Run 预检、`token/none` 鉴权 + CSRF、SSE）+ `go:embed` 内嵌 React 18/TS/AntD 五大页面 + Helm/VAP 强门禁 + Phase 4 CI | ✅ 完成 | ✅ **Codex (`gpt-6.3-astra`) 全量 11 P0 + 核心 P1/P2 整改并加锁回归测试** | **Kind 真集群 `E2E_PASS`**（React TS/Vitest/Vite + `go:embed` 实编通过；Kind 3 实例 `Idle` 启动、401 鉴权、内嵌 UI、动态下发 2 卡、真 2-GPU Pod 阻断 409、释放后 2→4 热重载、`device_lost` 演练、Console VAP 实测拒绝、Active 态直接 `helm uninstall` 零残留） | [phase4-report.md](phase4-report.md) / [console-ui-architecture.md](console-ui-architecture.md) |

---

## 2. E01 ~ E18 关键验收矩阵状态追踪

> 状态严格区分：`E2E_PASS`（真集群 CI 实测） / `INTEGRATION_PASS`（多组件真实 UDS/gRPC/C `.so` 集成测试） / `UNIT_PASS` / `NATIVE_UNVERIFIED`（待真实上游组件黑盒 E2E）。

| 编号 | 验收场景 | 归属阶段 | 当前验证状态 | 覆盖测试 / 证据位置 |
| :---: | :--- | :---: | :--- | :--- |
| **E01** | 同节点混部 NVIDIA L2 + Ascend L1 互不覆盖 | Phase 1C | `INTEGRATION_PASS` | `tests/phase1c/phase1c_gates_test.go` |
| **E02** | 两插件注册同一 `resourceName` 发布前拒绝 | Phase 1A | `INTEGRATION_PASS` | `tests/phase1a/phase1a_gates_test.go`、`pkg/ownership/plan.go` |
| **E03** | 两 Pod 共享同物理卡（HAMi 切分）独立视图与配额 | Phase 1B/1C/2 | **NVIDIA HAMi `v2.11.1` `E2E_PASS`** / 其他厂商 `INTEGRATION_PASS` | CI `kind-hami-l1b-e2e`（真 HAMi `v2.11.1` 双 Pod 并发共享同卡）、`tests/phase1b`、`tests/phase1c`、`tests/phase2` |
| **E04** | 无 GPU 请求 Pod 强制 0 授权设备（篡改 Env 不扩权） | Phase 1B/1C/2 | `INTEGRATION_PASS` | `tests/phase1b`、`tests/phase2`、生产 env-locked `libdcmi.so`（`codex_phase2_regression_test.go`） |
| **E05** | Agent `SIGKILL` 重启保留父目录 inode、过期不扩权、撤销不可重连 | Phase 1B/1C | `INTEGRATION_PASS` | `tests/phase0`（`P0-T09`）、`tests/phase1b` |
| **E06** | kubelet 重启自动重建 Socket 并重注册、Ledger 不重复扣减 | Phase 1A | `INTEGRATION_PASS` | `tests/phase1a`（Linux `inode+mtime` 联合校验）、`tests/remediation` |
| **E07** | HAMi 分配期间 Pod 强删或 Agent 中断回滚锁与注解 | Phase 1B | `INTEGRATION_PASS` | `tests/phase0`（`P0-T02` 4 崩溃点）、`tests/phase1b`、`codex_second_pass_regression_test.go`（P0-02） |
| **E08** | 同名 Pod 删后重建（新 `PodUID`）零继承 | Phase 1A/2 | `INTEGRATION_PASS` | `tests/phase1a`、`pkg/ledger/allocwatch.go` |
| **E09** | 多容器 Pod 按 `(PodUID, ContainerName)` 精准隔离 | Phase 1A/2 | `INTEGRATION_PASS` | `tests/phase1a`、倒序多容器回归（`codex_phase2_regression_test.go`） |
| **E10** | 单卡 `device_lost` 分层收敛与逐卡核算无重复扣减 | Phase 1B/3 | **DRA + Controller `E2E_PASS`** / DP+HAMi `INTEGRATION_PASS` | CI `kind-phase3-crd-dra-e2e`（`MockFaultPolicy` 注入 -> `acks.json` -> `ResourceSlice` 剔除）、`tests/phase1b` |
| **E11** | `driver_init_fail` 保持 PCI sysfs 正常、管理库 `Init()` 返回失败 | Phase 2 | `INTEGRATION_PASS` | `tests/phase2`（真实 C `libdcmi` + PCI sysfs）+ 混合厂商故障隔离（`codex_phase2_regression_test.go`） |
| **E12** | 故障注入 -> 清除 -> 再注入独立递增 `Sequence` 与多订阅方游标 | Phase 1B | `INTEGRATION_PASS` | `tests/phase1b` |
| **E13** | 4×32 GiB / 8×80 GiB 高显存最坏态 `proto.Size()` 预算 | Phase 1A/2 | `INTEGRATION_PASS` | `tests/phase0`（`P0-T07`）、`tests/phase1a`、9 份预设 Profile CI 校验、零分配 `ProtoSize` |
| **E14** | 未启 NRI 节点 L1 正常、启用 L2 明确拒绝（无 Webhook 伪装） | Phase 1A/1B | **真实 K3s `E2E_PASS`** | CI `k3s-e14-e2e`（K3s 显式禁用 NRI、`kmockctl doctor` 输出 `CAPABILITY REJECTED`、4 厂商 L1-A 与 Pod 实跑通过） |
| **E15** | CDI 缺失/过期/篡改/Epoch 漂移/硬件 Revision 漂移 Fail-Closed | Phase 2/3 | `INTEGRATION_PASS` | `tests/phase2`、`codex_phase2_regression_test.go`、DRA Claim CDI 跨 Claim 防重放与 NRI 消费侧门禁（`codex_phase3_regression_test.go`） |
| **E16** | 同卡池同时配置 DRA 与 Device Plugin 互斥拒绝 / 跨池共存 | Phase 3 | **Kind 真集群 `E2E_PASS`** | CI `kind-phase3-crd-dra-e2e`（同节点 NVIDIA DRA + Ascend DP 互斥共存实测）、`tests/phase3`、`codex_phase3_regression_test.go` |
| **E17** | 卸载 `kmockgpu` DaemonSet 无残留 Socket/标签/注解/CDI/ResourceSlice | Phase 1A/2/3 | **Kind（DP + DRA/CRD）& K3s `E2E_PASS`** | 3 个真集群 CI Job `helm uninstall` + `pre-delete` Hook 零残留校验全绿 |
| **E18** | 多节点 `simulated` 故障日志零污染宿主机内核日志 | Phase 1B | `INTEGRATION_PASS` | `tests/phase1b` |

---

## 3. 关键里程碑与提交记录

| 日期 | 提交 | 里程碑说明 | CI 结果 |
| :--- | :---: | :--- | :---: |
| 2026-12-19 | `4d72f90` -> `07602ce` | 完成架构设计方案 v2.1 与四大厂商契约矩阵 | — |
| 2026-12-19 | `77622c2` | 完成 Phase 0 + Phase 1（1A/1B/1C）、Codex Phase 1 评审 6 批整改、上线 GitHub CI | 暴露 2 个 Linux 环境问题 |
| 2026-12-19 | `627ae80` -> `7db6687` | 修复 Mokka 相对输出路径、Linux inode 复用检测、新增 Helm `pre-delete` 卸载排空 Hook 解决 E17 RBAC 抢删竞态 | [Run #50453352805](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50453352805) 4/4 PASS |
| 2026-12-19 | `5b0fab1` | 完成 Phase 2 主体实现（MetaX/KunlunXin Codec、统一 L2 硬件底座、AllocWatch、CDI E15、C Shims `libdcmi.so`/`libmockfs.so`、E11、CI C Shim Job） | [Run #50455463008](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50455463008) 5/5 PASS |
| 2026-12-20 | `1154650` -> `9944af6` | 完成 Codex Phase 2 深度评审全部 **10 P0 / 15 P1 / 6 P2** 整改 | [Run #50582176462](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50582176462) 5/5 PASS |
| 2026-12-20 | `7d72927` | 完成 Phase 3 主体实现与 Codex (`gpt-6.3-astra`) 一轮深度审查全部 **15 P0 / 23 P1 / 12 P2** 整改 | [Run #50592991653](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50592991653) 5/5 PASS |
| 2026-12-23 | `ac5a86c` -> `fac58a8` | 完成 `cmd/kmockgpu-procfs-hook/`（Linux `>= 5.12` Mount API 静态安全 OCI Hook）、三大真集群 CI E2E（Kind CRD+DRA、Kind 真实 HAMi `v2.11.1` 并发共享、K3s `E14`）、Codex (`gpt-6.3-astra`) 二轮复审全部 **9 P0** 与核心 P1/CI 整改、`ProtoSize` 零分配优化 | [Run #51334959877](https://github.com/hyperbolic-c/kmockgpu/actions/runs/51334959877) **8/8 PASS** |
| 2026-12-23 | `b388695` -> `2d724e3` | 完成 Phase 4 三实例可视化管控平台（4A 动态 `Idle`/热重载 Agent + 状态回传/覆写同步；4B `kmockgpu-console` 4 厂商预设/5 步预检/鉴权/SSE/Helm/VAP；4C React 18+TS+AntD 内嵌 UI + Phase 4 CI）、Codex (`gpt-6.3-astra`) 11 P0 + 核心 P1/P2 整改、消除预检只读根文件系统 `/tmp` 写依赖 | [Run #51371543937](https://github.com/hyperbolic-c/kmockgpu/actions/runs/51371543937) **10/10 PASS** |

---

## 4. 仅剩的外部硬件依赖项（Non-Code / Hardware-Gated）

除受物理卡/商业头文件约束的外部事项外，架构规划中的所有工程与真集群 CI 验证目标均已闭环：
1. **国产卡 L2 证据升级（Grade `[D]` -> `[B]`）**：获取 MetaX `mxsml.h` 与 KunlunXin `xpuml.h` 官方头文件（[acquisition-checklist.md](vendors/acquisition-checklist.md)）后，将两者的 L2 Shim 从 Grade `[D]` 升级至 Grade `[B]` 并放开 Schema 门禁。
2. **真机厂商组件黑盒实测**：在具备对应镜像/硬件授权的环境中使用 `kmock-capture` 采集真机 Golden Snapshot 并与 `ascend-device-plugin` / `npu-exporter` / 启用 NRI 的 containerd L2 集群执行黑盒联调。
