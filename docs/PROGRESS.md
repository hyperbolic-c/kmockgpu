# kmockgpu 实施总进度追踪（PROGRESS）

> **最后更新**：2026-12-20 | **当前基线提交**：`9944af6`（`main`）
> **架构基线**：[docs/architecture.md](architecture.md)（v2.1）
> **目标版本基线**：Kubernetes `v1.38.0`（Kind `v0.33.0` / `v1.37.0`、K3s `v1.37.4+k3s1`）、containerd `v2.4.3`、HAMi `v2.11.1`、NVIDIA Mokka `12eb12e`
> **最新 CI 验证**：[GitHub Actions Run #50582176462](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50582176462)（**5/5 Job 全绿**）

---

## 1. 分阶段总览

| 阶段 | 核心目标 | 代码与接线 | Codex 评审 | 验证等级 | 详细报告 |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Phase 0** | 版本锁基线、证据索引、`P0-T01 ~ P0-T10` 高风险原型（WAL/锁/Mokka 严格隔离/Ascend `memoryFactor` 最坏态预算/UDS 重启撤销） | ✅ 完成 | ✅ 已融入 v2.1 | `INTEGRATION_PASS` + Mokka `.so` CI 实编 `PASS` | [phase0-report.md](phase0-report.md) |
| **Phase 1A** | `MockNodeProfile` 严格校验、资源级 `OwnershipPlan`、Per-Surface Reconciler、真实 kubelet v1beta1 Device Plugin gRPC、四厂商整卡 L1-A、`kmockctl` / `kmock-smi` / Unified L1 Exporter、Helm + VAP + `pre-delete` Hook | ✅ 完成 | ✅ 14 P0 / 11 P1 全部闭环 | **Kind 真集群 `E2E_PASS`**（4 厂商注册、Pod 调度与 `Allocate`、VAP、`/metrics`、E17 卸载零残留） | [phase1-report.md](phase1-report.md) |
| **Phase 1B** | NVIDIA & Ascend HAMi `v2.11.1` 完整四阶段 Codec、WAL 事务协调器、`FaultEngine` 逐卡故障核算、3 态内核日志（默认 `simulated`）、显式遥测覆写 | ✅ 完成 | ✅ 全部闭环 | `INTEGRATION_PASS`（真 HAMi 调度器联调 `NATIVE_UNVERIFIED`） | [phase1-report.md](phase1-report.md) |
| **Phase 1C** | 锁定版 NVIDIA Mokka (`12eb12e`) 最小严格隔离补丁、只读 `EmptyView`/`AllocationView`/`ManagementView`、`kmockgpu-nri` 常驻插件、同节点混部 | ✅ 完成 | ✅ 全部闭环 | `INTEGRATION_PASS` + Mokka `.so` CI 实编 `PASS`（真 containerd NRI `NATIVE_UNVERIFIED`） | [phase1-report.md](phase1-report.md) |
| **Phase 2** | MetaX（整卡 + sGPU）& KunlunXin（整卡 + vXPU）生产级 Codec 与从属资源注册、统一多厂商 L2 硬件渲染、Multi-Source `AllocWatch`、Agent 签名 CDI `E15`、多厂商 NRI、C11 `libkmock_client.a` + Ascend `libdcmi.so`（MindCluster 11 符号）+ `libmockfs.so`、Dockerfile/Helm 生产全接线、`E11` | ✅ 完成 | ✅ **10 P0 / 15 P1 / 6 P2 全部整改并 CI 全绿** | `INTEGRATION_PASS`（C `.so` `dlopen` 实测 + Docker 镜像内 Shim 校验 `PASS`；原生上游组件黑盒联调 `NATIVE_UNVERIFIED`） | [phase2-report.md](phase2-report.md) / [compatibility-matrix.md](compatibility-matrix.md) |
| **Phase 3** | 集群级 CRD 控制器（`MockAcceleratorProfile` / `MockNodePool` / `MockFaultPolicy`）、完整 K8s DRA（`ResourceSlice` + `NodePrepareResources` + `E16` 互斥校验）、`kmock-capture` 自动化保真回归、KWOK 分片数据面评估 | ⏳ 待启动 | — | `NOT_STARTED` | 见 [architecture.md](architecture.md) §7 |

---

## 2. E01 ~ E18 关键验收矩阵状态追踪

> 状态严格区分：`E2E_PASS`（真集群 CI 实测） / `INTEGRATION_PASS`（多组件真实 UDS/gRPC/C `.so` 集成测试） / `UNIT_PASS` / `NATIVE_UNVERIFIED`（待真实上游组件黑盒 E2E） / `PLANNED`（Phase 3）。

| 编号 | 验收场景 | 归属阶段 | 当前验证状态 | 覆盖测试 / 证据位置 |
| :---: | :--- | :---: | :--- | :--- |
| **E01** | 同节点混部 NVIDIA L2 + Ascend L1 互不覆盖 | Phase 1C | `INTEGRATION_PASS` | `tests/phase1c/phase1c_gates_test.go` |
| **E02** | 两插件注册同一 `resourceName` 发布前拒绝 | Phase 1A | `INTEGRATION_PASS` | `tests/phase1a/phase1a_gates_test.go`、`pkg/ownership/plan.go` |
| **E03** | 两 Pod 共享同物理卡（HAMi 切分）独立视图与配额 | Phase 1B/1C/2 | `INTEGRATION_PASS` | `tests/phase1b`、`tests/phase1c`、`tests/phase2`（MetaX sGPU / Kunlun vXPU） |
| **E04** | 无 GPU 请求 Pod 强制 0 授权设备（篡改 Env 不扩权） | Phase 1B/1C/2 | `INTEGRATION_PASS` | `tests/phase1b`、`tests/phase2`、生产 env-locked `libdcmi.so`（`codex_phase2_regression_test.go`） |
| **E05** | Agent `SIGKILL` 重启保留父目录 inode、过期不扩权、撤销不可重连 | Phase 1B/1C | `INTEGRATION_PASS` | `tests/phase0`（`P0-T09`）、`tests/phase1b` |
| **E06** | kubelet 重启自动重建 Socket 并重注册、Ledger 不重复扣减 | Phase 1A | `INTEGRATION_PASS` | `tests/phase1a`（Linux `inode+mtime` 联合校验）、`tests/remediation` |
| **E07** | HAMi 分配期间 Pod 强删或 Agent 中断回滚锁与注解 | Phase 1B | `INTEGRATION_PASS` | `tests/phase0`（`P0-T02` 4 崩溃点）、`tests/phase1b`、`tests/remediation` |
| **E08** | 同名 Pod 删后重建（新 `PodUID`）零继承 | Phase 1A/2 | `INTEGRATION_PASS` | `tests/phase1a`、`pkg/ledger/allocwatch.go` |
| **E09** | 多容器 Pod 按 `(PodUID, ContainerName)` 精准隔离 | Phase 1A/2 | `INTEGRATION_PASS` | `tests/phase1a`、倒序多容器回归（`codex_phase2_regression_test.go`） |
| **E10** | 单卡 `device_lost` 分层收敛与逐卡核算无重复扣减 | Phase 1B | `INTEGRATION_PASS` | `tests/phase0`（`P0-T08`）、`tests/phase1b`、`tests/phase2`（模拟外部自愈闭环） |
| **E11** | `driver_init_fail` 保持 PCI sysfs 正常、管理库 `Init()` 返回失败 | Phase 2 | `INTEGRATION_PASS` | `tests/phase2`（真实 C `libdcmi` + PCI sysfs）+ 混合厂商故障隔离（`codex_phase2_regression_test.go`） |
| **E12** | 故障注入 -> 清除 -> 再注入独立递增 `Sequence` 与多订阅方游标 | Phase 1B | `INTEGRATION_PASS` | `tests/phase1b` |
| **E13** | 4×32 GiB / 8×80 GiB 高显存最坏态 `proto.Size()` 预算 | Phase 1A/2 | `INTEGRATION_PASS` | `tests/phase0`（`P0-T07`）、`tests/phase1a`、7 份预设 Profile CI 校验 |
| **E14** | 未启 NRI 节点 L1 正常、启用 L2 明确拒绝（无 Webhook 伪装） | Phase 1A/1B | `UNIT_PASS` / K3s 真集群 `UNVERIFIED` | `tests/phase1a`、`tests/phase1b` |
| **E15** | CDI 缺失/过期/篡改/Epoch 漂移/硬件 Revision 漂移 Fail-Closed | Phase 2 | `INTEGRATION_PASS` | `tests/phase2` + Agent HMAC 防篡改回归（`codex_phase2_regression_test.go`） |
| **E16** | 同卡池同时配置 DRA 与 Device Plugin 互斥拒绝 | Phase 3 | `PLANNED` | 待 Phase 3 DRA 实施 |
| **E17** | 卸载 `kmockgpu` DaemonSet 无残留 Socket/标签/注解/CDI | Phase 1A/2 | **`E2E_PASS`**（单节点 Kind） | Kind CI `helm uninstall` + `pre-delete` Hook 校验通过 |
| **E18** | 多节点 `simulated` 故障日志零污染宿主机内核日志 | Phase 1B | `INTEGRATION_PASS` | `tests/phase1b` |

---

## 3. 关键里程碑与提交记录

| 日期 | 提交 | 里程碑说明 | CI 结果 |
| :--- | :---: | :--- | :---: |
| 2026-12-19 | `4d72f90` -> `07602ce` | 完成架构设计方案 v2.1 与四大厂商契约矩阵 | — |
| 2026-12-19 | `77622c2` | 完成 Phase 0 + Phase 1（1A/1B/1C）、Codex Phase 1 评审 6 批整改、上线 GitHub CI | 暴露 2 个 Linux 环境问题 |
| 2026-12-19 | `627ae80` -> `7db6687` | 修复 Mokka 相对输出路径、Linux inode 复用检测、新增 Helm `pre-delete` 卸载排空 Hook 解决 E17 RBAC 抢删竞态 | [Run #50453352805](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50453352805) 4/4 PASS |
| 2026-12-19 | `5b0fab1` | 完成 Phase 2 主体实现（MetaX/KunlunXin Codec、统一 L2 硬件底座、AllocWatch、CDI E15、C Shims `libdcmi.so`/`libmockfs.so`、E11、CI C Shim Job） | [Run #50455463008](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50455463008) 5/5 PASS |
| 2026-12-20 | `1154650` -> `9944af6` | 完成 Codex Phase 2 深度评审全部 **10 P0 / 15 P1 / 6 P2** 整改（全链路生产接线、RFC 6902 Patch-only RBAC、env-locked C Shim + 递归下降 JSON 解析 + MindCluster 11 符号、Agent HMAC CDI、Ticket TTL + PreCommitValidator、二级资源注册、Dockerfile/Helm 交付） | [Run #50582176462](https://github.com/hyperbolic-c/kmockgpu/actions/runs/50582176462) **5/5 PASS** |

---

## 4. 当前待推进事项（Next Steps）

1. **可选复审与真原生组件 E2E**：
   - 在 CI 中新增 **HAMi `v2.11.1` 真调度器 L1-B E2E**、**containerd NRI 真运行时 L2 E2E** 与 **K3s `E14` E2E**，将 `NATIVE_UNVERIFIED` 项升级为真集群 `E2E_PASS`；
   - 获取 MetaX `mxsml.h` 与 KunlunXin `xpuml.h` 官方头文件（[acquisition-checklist.md](vendors/acquisition-checklist.md)）后，将两者的 L2 Shim 从 Grade `[D]` 升级至 Grade `[B]` 并放开 Schema 门禁。
2. **Phase 3 规划**：
   - 集群级 CRD 控制器（`MockAcceleratorProfile` / `MockNodePool` / `MockFaultPolicy`）；
   - 完整 K8s DRA 契约（`ResourceSlice` + `NodePrepareResources` / `NodeUnprepareResources` + CDI 交付 + `E16` 互斥校验）；
   - `kmock-capture` 四步真机取证与自动化保真回归流水线。
