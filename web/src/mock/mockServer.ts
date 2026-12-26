import yaml from 'js-yaml';
import type {
  AuthMe,
  DeviceStatusSnapshot,
  GroupBuildRequest,
  GroupStatusSnapshot,
  MockAcceleratorProfile,
  MockFaultPolicy,
  MockNodePool,
  NodeConflict,
  NodeDetail,
  NodeGPUConfigApplyResult,
  NodeGPUConfigDeleteResult,
  OverviewSummary,
  PreflightCheck,
  PreflightResult,
  ProfileValidationResult,
  UIConfig,
  VendorSummary,
} from '../types/api';
import {
  MOCK_DEMO_TOKEN,
  MOCK_PRESETS,
  createInitialMockState,
  makeMockDevices,
  type MockClusterState,
} from './fixtures';

const BUDGET_LIMIT_BYTES = 3 * 1024 * 1024; // 3 MiB safe ListAndWatch budget

export class MockAPIError extends Error {
  status: number;
  code: string;
  details?: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

type EventListener = (eventType: string) => void;

let state: MockClusterState = (() => {
  const initial = createInitialMockState();
  if (typeof window !== 'undefined') {
    const authParam = new URLSearchParams(window.location.search).get('mockAuth');
    if (authParam === 'token') {
      initial.authMode = 'token';
      initial.authenticated = false;
    }
  }
  return initial;
})();
const listeners = new Set<EventListener>();

function emitEvent(eventType: string) {
  for (const fn of listeners) {
    fn(eventType);
  }
}

export function subscribeMockEvents(fn: EventListener): () => void {
  listeners.add(fn);
  return () => {
    listeners.delete(fn);
  };
}

export function resetMockState(authMode?: 'token' | 'none') {
  const targetAuth = authMode ?? state.authMode;
  state = createInitialMockState();
  state.authMode = targetAuth;
  state.authenticated = targetAuth === 'none';
  emitEvent('node.config.updated');
}

export function setMockAuthMode(mode: 'token' | 'none') {
  state.authMode = mode;
  state.authenticated = mode === 'none';
  emitEvent('node.config.updated');
}

export function getMockAuthMode(): 'token' | 'none' {
  return state.authMode;
}

function clone<T>(val: T): T {
  return JSON.parse(JSON.stringify(val)) as T;
}

function matchesSelector(
  labels: Record<string, string>,
  selector?: Record<string, string>,
): boolean {
  if (!selector || Object.keys(selector).length === 0) return false;
  return Object.entries(selector).every(([k, v]) => labels[k] === v);
}

function recomputePoolMatches() {
  for (const pool of state.nodePools) {
    const matched = state.nodes
      .filter((n) => matchesSelector(n.labels, pool.spec.nodeSelector))
      .map((n) => n.name);
    const conflicted: string[] = [];
    if (!pool.spec.paused) {
      for (const nodeName of matched) {
        const overlapping = state.nodePools.filter(
          (other) =>
            !other.spec.paused &&
            other.metadata.name !== pool.metadata.name &&
            matchesSelector(
              state.nodes.find((n) => n.name === nodeName)?.labels ?? {},
              other.spec.nodeSelector,
            ),
        );
        if (overlapping.length > 0) {
          conflicted.push(nodeName);
        }
      }
    }
    pool.status = {
      matchedNodes: matched,
      syncedNodes: pool.spec.paused ? [] : matched.filter((m) => !conflicted.includes(m)),
      conflictedNodes: conflicted,
    };
  }
}

function recomputeFaultsOnDevices() {
  for (const node of state.nodes) {
    if (!node.status?.devices) continue;
    for (const dev of node.status.devices) {
      dev.activeFaults = [];
      dev.healthy = true;
      dev.busPresent = true;
      dev.driverInitFailed = false;
    }
  }

  for (const pol of state.faultPolicies) {
    const applied: NonNullable<NonNullable<MockFaultPolicy['status']>['appliedFaults']> = [];
    const activeNodes = new Set<string>();

    if (pol.spec.enabled && pol.spec.action !== 'clear') {
      for (const node of state.nodes) {
        if (!node.status?.devices) continue;
        const nodeMatches =
          (pol.spec.nodeNames && pol.spec.nodeNames.includes(node.name)) ||
          matchesSelector(node.labels, pol.spec.nodeSelector);
        if (!nodeMatches) continue;

        for (const dev of node.status.devices) {
          const sel = pol.spec.deviceSelector;
          if (sel.vendor && dev.vendor !== sel.vendor) continue;
          if (sel.groupName && dev.groupName !== sel.groupName) continue;
          if (sel.deviceUID && dev.uid !== sel.deviceUID) continue;
          if (sel.slotKeys && sel.slotKeys.length > 0 && !sel.slotKeys.includes(dev.slotKey)) {
            continue;
          }

          if (!dev.activeFaults) dev.activeFaults = [];
          if (!dev.activeFaults.includes(pol.spec.faultType)) {
            dev.activeFaults.push(pol.spec.faultType);
          }
          if (
            pol.spec.faultType === 'device_lost' ||
            pol.spec.faultType === 'device_bus_absent' ||
            pol.spec.faultType === 'driver_init_fail' ||
            pol.spec.faultType === 'ecc_double_bit'
          ) {
            dev.healthy = false;
          }
          if (pol.spec.faultType === 'device_bus_absent') {
            dev.busPresent = false;
          }
          if (pol.spec.faultType === 'driver_init_fail') {
            dev.driverInitFailed = true;
          }

          activeNodes.add(node.name);
          applied.push({
            nodeName: node.name,
            deviceUID: dev.uid,
            faultType: pol.spec.faultType,
            sequence: applied.length + 1,
            appliedAt: new Date().toISOString(),
          });
        }
      }
    }

    pol.status = {
      phase: pol.spec.enabled ? (applied.length > 0 ? 'Active' : 'Pending') : 'Disabled',
      activeNodes: Array.from(activeNodes),
      appliedFaults: applied,
    };
  }

  for (const node of state.nodes) {
    if (!node.status?.groups || !node.status.devices) continue;
    for (const grp of node.status.groups) {
      grp.healthyCount = node.status.devices.filter(
        (d) => d.groupName === grp.name && d.healthy,
      ).length;
    }
  }
}

function buildOverview(): OverviewSummary {
  const byVendor: Record<string, VendorSummary> = {};
  const ov: OverviewSummary = {
    totalNodes: state.nodes.length,
    activeMockNodes: 0,
    idleNodes: 0,
    blockedNodes: 0,
    errorNodes: 0,
    offlineNodes: 0,
    totalDevices: 0,
    healthyDevices: 0,
    allocatedDevices: 0,
    activeAllocations: 0,
    activeFaults: 0,
    profileCount: state.profiles.length,
    nodePoolCount: state.nodePools.length,
    faultPolicyCount: state.faultPolicies.length,
    byVendor,
  };

  for (const n of state.nodes) {
    if (!n.agentOnline) {
      ov.offlineNodes++;
      continue;
    }
    if (n.phase === 'Active') ov.activeMockNodes++;
    else if (n.phase === 'Idle') ov.idleNodes++;
    else if (n.phase === 'Blocked') {
      ov.blockedNodes++;
      ov.activeMockNodes++;
    } else if (n.phase === 'Error') ov.errorNodes++;

    const allocatedUIDs = new Set<string>();
    for (const alloc of n.status?.allocations ?? []) {
      ov.activeAllocations++;
      for (const e of alloc.entries) {
        allocatedUIDs.add(e.deviceUID);
      }
    }
    for (const d of n.status?.devices ?? []) {
      ov.totalDevices++;
      const vs = byVendor[d.vendor] ?? { total: 0, healthy: 0, allocated: 0 };
      vs.total++;
      if (d.healthy) {
        ov.healthyDevices++;
        vs.healthy++;
      }
      if (allocatedUIDs.has(d.uid)) {
        ov.allocatedDevices++;
        vs.allocated++;
      }
      byVendor[d.vendor] = vs;
      ov.activeFaults += d.activeFaults?.length ?? 0;
    }
  }

  return ov;
}

function estimateGroupsProtoBytes(groups: GroupBuildRequest[]): number {
  let maxBytes = 256;
  for (const g of groups) {
    const preset = MOCK_PRESETS.find((p) => p.id === g.presetID);
    const memGiB = preset?.memoryGiB ?? 32;
    let units = g.count;
    if (g.mode === 'hami') {
      if (preset?.vendor === 'ascend' || preset?.vendor === 'kunlunxin') {
        const factor = Math.max(1, g.memoryFactor ?? Math.ceil((g.count * memGiB * 1024) / 70000));
        units = Math.ceil((g.count * memGiB * 1024) / factor);
      } else {
        units = g.count * (g.maxInstances ?? 4);
      }
    }
    const sz = units * 48;
    if (sz > maxBytes) maxBytes = sz;
  }
  return maxBytes;
}

function runNodePreflight(
  node: NodeDetail,
  payload: { profileRef?: string; groups?: GroupBuildRequest[] },
  isDelete = false,
): PreflightResult {
  const checks: PreflightCheck[] = [];
  let ok = true;
  let statusCode = 200;

  let groupsToCheck: GroupBuildRequest[] = [];
  let needsL2 = false;
  let needsDRA = false;
  let needsHAMi = false;

  if (!isDelete) {
    if (payload.profileRef) {
      const prof = state.profiles.find((p) => p.metadata.name === payload.profileRef);
      if (!prof) {
        return {
          ok: false,
          statusCode: 422,
          checks: [
            {
              name: 'schema',
              passed: false,
              code: 'PROFILE_NOT_FOUND',
              message: `Profile "${payload.profileRef}" 不存在`,
            },
          ],
          worstCaseProtoBytes: 0,
          budgetLimitBytes: BUDGET_LIMIT_BYTES,
          requiresDrain: false,
        };
      }
      needsL2 = prof.spec.acceleratorGroups.some((g) => g.fidelity === 'l2');
      needsDRA = prof.spec.acceleratorGroups.some((g) => Boolean(g.dra));
      needsHAMi = prof.spec.acceleratorGroups.some((g) => Boolean(g.hami?.enabled));
    } else if (payload.groups && payload.groups.length > 0) {
      groupsToCheck = payload.groups;
      for (const g of groupsToCheck) {
        const preset = MOCK_PRESETS.find((p) => p.id === g.presetID);
        if (!preset) {
          return {
            ok: false,
            statusCode: 422,
            checks: [
              {
                name: 'schema',
                passed: false,
                code: 'INVALID_PRESET_GROUP',
                message: `未知硬件预设 "${g.presetID}"`,
              },
            ],
            worstCaseProtoBytes: 0,
            budgetLimitBytes: BUDGET_LIMIT_BYTES,
            requiresDrain: false,
          };
        }
        if (g.fidelity === 'l2' && !preset.l2Supported) {
          return {
            ok: false,
            statusCode: 422,
            checks: [
              {
                name: 'schema',
                passed: false,
                code: 'L2_SCHEMA_GATED',
                message: `预设 "${preset.displayName}" 暂不支持 L2：${preset.l2Note ?? 'Schema gated'}`,
              },
            ],
            worstCaseProtoBytes: 0,
            budgetLimitBytes: BUDGET_LIMIT_BYTES,
            requiresDrain: false,
          };
        }
        if (g.fidelity === 'l2') needsL2 = true;
        if (g.mode === 'dra') needsDRA = true;
        if (g.mode === 'hami') needsHAMi = true;
      }
    } else {
      return {
        ok: false,
        statusCode: 422,
        checks: [
          {
            name: 'schema',
            passed: false,
            code: 'EMPTY_GROUPS',
            message: '请指定至少一个加速卡组或已有 Profile 模板',
          },
        ],
        worstCaseProtoBytes: 0,
        budgetLimitBytes: BUDGET_LIMIT_BYTES,
        requiresDrain: false,
      };
    }
  }

  checks.push({
    name: 'schema',
    passed: true,
    message: 'Schema 与 OwnershipPlan 校验通过',
  });

  const worstCaseProtoBytes = isDelete ? 0 : estimateGroupsProtoBytes(groupsToCheck);
  if (worstCaseProtoBytes > BUDGET_LIMIT_BYTES) {
    ok = false;
    statusCode = 422;
    checks.push({
      name: 'proto_budget',
      passed: false,
      code: 'BUDGET_EXCEEDED',
      message: `最坏态 ListAndWatch 体积 ${worstCaseProtoBytes} B 超过预算 ${BUDGET_LIMIT_BYTES} B`,
    });
  } else {
    checks.push({
      name: 'proto_budget',
      passed: true,
      message: `最坏态 ListAndWatch 体积 ${worstCaseProtoBytes} B <= 3 MiB 预算`,
    });
  }

  const perNodePoolName = `node-${node.name}`;
  const conflictingPools = state.nodePools
    .filter(
      (p) =>
        !p.spec.paused &&
        p.metadata.name !== perNodePoolName &&
        matchesSelector(node.labels, p.spec.nodeSelector),
    )
    .map((p) => p.metadata.name);

  const conflictedNodes: NodeConflict[] = [];
  if (!isDelete && conflictingPools.length > 0) {
    ok = false;
    if (statusCode === 200) statusCode = 409;
    conflictedNodes.push({
      nodeName: node.name,
      pools: [perNodePoolName, ...conflictingPools],
    });
    checks.push({
      name: 'pool_overlap',
      passed: false,
      code: 'NODE_POOL_CONFLICT',
      message: `节点 ${node.name} 已被节点池 ${conflictingPools.join(', ')} 命中，存在重叠冲突`,
    });
  } else {
    checks.push({
      name: 'pool_overlap',
      passed: true,
      message: `无节点池重叠冲突（命中节点：${node.name}）`,
    });
  }

  if (!isDelete) {
    const capErrs: string[] = [];
    if (!node.agentOnline || !node.status) {
      capErrs.push(`节点 ${node.name} Agent 离线或心跳超时 (Fail-Closed)`);
    } else {
      if (needsL2 && !node.status.capabilities.l2Supported) {
        capErrs.push(
          `节点 ${node.name} 不支持 L2 保真层：${node.status.capabilities.l2RejectReason ?? '无 NRI'}`,
        );
      }
      if (needsDRA && !node.status.capabilities.draEnabled) {
        capErrs.push(`节点 ${node.name} 未开启 DRA (--enable-dra=true)`);
      }
      if (needsHAMi && !node.status.capabilities.hamiSupported) {
        capErrs.push(`节点 ${node.name} 未开启 HAMi Pod 协调权限`);
      }
    }
    if (capErrs.length > 0) {
      ok = false;
      statusCode = 422;
      checks.push({
        name: 'node_capabilities',
        passed: false,
        code: 'CAPABILITY_UNSUPPORTED',
        message: capErrs.join('；'),
      });
    } else {
      checks.push({
        name: 'node_capabilities',
        passed: true,
        message: '目标节点满足 L1/L2、HAMi、DRA 与外部插件互斥检查',
      });
    }
  }

  const blockingPods = (node.status?.allocations ?? []).map((a) => ({
    podUID: a.podUID,
    namespace: a.namespace,
    podName: a.podName,
    containerName: a.containerName,
    devices: a.entries.map((e) => e.deviceUID),
  }));

  if (blockingPods.length > 0) {
    ok = false;
    if (statusCode === 200) statusCode = 409;
    checks.push({
      name: 'active_allocations',
      passed: false,
      code: 'ACTIVE_ALLOCATIONS_BLOCKING',
      message: `存在 ${blockingPods.length} 个活动 GPU Pod 占用，需先排空后再变更配置`,
    });
  } else {
    checks.push({
      name: 'active_allocations',
      passed: true,
      message: '无活动 GPU Pod 阻断变更',
    });
  }

  return {
    ok,
    statusCode,
    checks,
    worstCaseProtoBytes,
    budgetLimitBytes: BUDGET_LIMIT_BYTES,
    matchedNodes: [node.name],
    conflictedNodes: conflictedNodes.length > 0 ? conflictedNodes : undefined,
    blockingPods: blockingPods.length > 0 ? blockingPods : undefined,
    requiresDrain: blockingPods.length > 0,
  };
}

function applyNodeGPUConfig(
  node: NodeDetail,
  payload: { profileRef?: string; groups?: GroupBuildRequest[] },
): NodeGPUConfigApplyResult {
  const preflight = runNodePreflight(node, payload, false);
  if (!preflight.ok) {
    throw new MockAPIError(
      preflight.statusCode,
      'PREFLIGHT_FAILED',
      '配置未通过预检门禁',
      preflight,
    );
  }

  const poolName = `node-${node.name}`;
  let profileName = payload.profileRef || poolName;
  const groupsSnap: GroupStatusSnapshot[] = [];
  const devicesSnap: DeviceStatusSnapshot[] = [];
  let idxOffset = 0;

  if (payload.profileRef) {
    const prof = state.profiles.find((p) => p.metadata.name === payload.profileRef)!;
    for (const g of prof.spec.acceleratorGroups) {
      const memBytes = g.resources?.physical?.memoryBytes ?? 32 * 1024 * 1024 * 1024;
      const devs = makeMockDevices({
        nodeName: node.name,
        groupName: g.name,
        vendor: g.vendor,
        model: g.model,
        count: g.count,
        memoryBytes: memBytes,
        startIndex: idxOffset,
      });
      idxOffset += g.count;
      devicesSnap.push(...devs);
      groupsSnap.push({
        name: g.name,
        vendor: g.vendor,
        model: g.model,
        fidelity: g.fidelity,
        allocationEngine: g.dra ? 'dra' : 'device-plugin',
        hamiEnabled: Boolean(g.hami?.enabled),
        draEnabled: Boolean(g.dra),
        count: g.count,
        healthyCount: g.count,
      });
    }
  } else {
    const reqGroups = payload.groups ?? [];
    for (let gi = 0; gi < reqGroups.length; gi++) {
      const g = reqGroups[gi];
      const preset = MOCK_PRESETS.find((p) => p.id === g.presetID)!;
      const groupName = g.groupName?.trim() || `${preset.id}-${g.mode}-pool${gi > 0 ? `-${gi}` : ''}`;
      const devs = makeMockDevices({
        nodeName: node.name,
        groupName,
        vendor: preset.vendor,
        model: preset.model,
        count: g.count,
        memoryBytes: preset.memoryBytes,
        startIndex: idxOffset,
      });
      idxOffset += g.count;
      devicesSnap.push(...devs);
      groupsSnap.push({
        name: groupName,
        vendor: preset.vendor,
        model: preset.model,
        fidelity: g.fidelity,
        allocationEngine: g.mode === 'dra' ? 'dra' : 'device-plugin',
        hamiEnabled: g.mode === 'hami',
        draEnabled: g.mode === 'dra',
        count: g.count,
        healthyCount: g.count,
        resourceNames: [g.mode === 'dra' ? preset.draDriverName : preset.wholeCardResource],
      });
    }
  }

  const now = new Date().toISOString();
  const hash = `sha256:mock${Date.now().toString(16)}`;
  node.phase = 'Active';
  node.bindingMode = 'per-node';
  node.poolName = poolName;
  node.profileName = profileName;
  node.managedBy = 'kmockgpu-console';
  node.labels['kmockgpu.io/managed'] = 'true';
  if (node.status) {
    node.status.phase = 'Active';
    node.status.revision = (node.status.revision ?? 0) + 1;
    node.status.appliedProfileName = profileName;
    node.status.appliedProfileHash = hash;
    node.status.desiredProfileHash = hash;
    node.status.blockedReason = undefined;
    node.status.blockingPods = undefined;
    node.status.groups = groupsSnap;
    node.status.devices = devicesSnap;
    node.status.updatedAt = now;
    node.status.heartbeatAt = now;
  }

  const existingPoolIdx = state.nodePools.findIndex((p) => p.metadata.name === poolName);
  const newPool: MockNodePool = {
    apiVersion: 'kmockgpu.io/v1alpha1',
    kind: 'MockNodePool',
    metadata: {
      name: poolName,
      labels: {
        'kmockgpu.io/managed-by': 'kmockgpu-console',
        'kmockgpu.io/binding-mode': 'per-node',
      },
    },
    spec: {
      nodeSelector: { 'kubernetes.io/hostname': node.name },
      profileRef: profileName,
      paused: false,
    },
    status: { matchedNodes: [node.name], syncedNodes: [node.name], conflictedNodes: [] },
  };
  if (existingPoolIdx >= 0) {
    state.nodePools[existingPoolIdx] = newPool;
  } else {
    state.nodePools.push(newPool);
  }

  recomputePoolMatches();
  recomputeFaultsOnDevices();
  emitEvent('node.config.updated');

  return { nodeName: node.name, poolName, profileName, preflight };
}

function previewNodePool(pool: MockNodePool): PreflightResult {
  const checks: PreflightCheck[] = [];
  let ok = true;
  let statusCode = 200;

  if (!pool.metadata?.name?.trim()) {
    ok = false;
    statusCode = 422;
    checks.push({ name: 'schema', passed: false, code: 'INVALID_POOL', message: '节点池名称不能为空' });
  } else if (!state.profiles.some((p) => p.metadata.name === pool.spec?.profileRef)) {
    ok = false;
    statusCode = 422;
    checks.push({
      name: 'schema',
      passed: false,
      code: 'PROFILE_NOT_FOUND',
      message: `引用的 Profile "${pool.spec?.profileRef}" 不存在`,
    });
  } else {
    checks.push({ name: 'schema', passed: true, message: 'MockNodePool 校验通过' });
  }

  const matchedNodes = state.nodes
    .filter((n) => matchesSelector(n.labels, pool.spec?.nodeSelector))
    .map((n) => n.name);

  const conflictedNodes: NodeConflict[] = [];
  if (!pool.spec?.paused) {
    for (const nodeName of matchedNodes) {
      const node = state.nodes.find((n) => n.name === nodeName)!;
      const others = state.nodePools
        .filter(
          (p) =>
            !p.spec.paused &&
            p.metadata.name !== pool.metadata.name &&
            matchesSelector(node.labels, p.spec.nodeSelector),
        )
        .map((p) => p.metadata.name);
      if (others.length > 0) {
        conflictedNodes.push({ nodeName, pools: [pool.metadata.name, ...others] });
      }
    }
  }

  if (conflictedNodes.length > 0) {
    ok = false;
    if (statusCode === 200) statusCode = 409;
    checks.push({
      name: 'pool_overlap',
      passed: false,
      code: 'NODE_POOL_CONFLICT',
      message: `检测到 ${conflictedNodes.length} 台节点与已有节点池重叠`,
    });
  } else {
    checks.push({
      name: 'pool_overlap',
      passed: true,
      message: `匹配 ${matchedNodes.length} 台节点，无重叠冲突`,
    });
  }

  return {
    ok,
    statusCode,
    checks,
    worstCaseProtoBytes: 1024,
    budgetLimitBytes: BUDGET_LIMIT_BYTES,
    matchedNodes,
    conflictedNodes: conflictedNodes.length > 0 ? conflictedNodes : undefined,
    requiresDrain: false,
  };
}

function validateProfilePayload(payload: {
  yaml?: string;
  profile?: MockAcceleratorProfile;
}): ProfileValidationResult {
  const errors: string[] = [];
  let prof: MockAcceleratorProfile | null = payload.profile ?? null;
  if (payload.yaml !== undefined) {
    try {
      prof = yaml.load(payload.yaml) as MockAcceleratorProfile;
    } catch (e) {
      return {
        valid: false,
        errors: [`YAML 解析失败：${e instanceof Error ? e.message : String(e)}`],
        worstCaseProtoBytes: 0,
        budgetLimitBytes: BUDGET_LIMIT_BYTES,
      };
    }
  }
  if (!prof || typeof prof !== 'object') {
    return {
      valid: false,
      errors: ['Profile 内容为空或格式无效'],
      worstCaseProtoBytes: 0,
      budgetLimitBytes: BUDGET_LIMIT_BYTES,
    };
  }
  if (!prof.metadata?.name) errors.push('metadata.name 不能为空');
  if (!Array.isArray(prof.spec?.acceleratorGroups) || prof.spec.acceleratorGroups.length === 0) {
    errors.push('spec.acceleratorGroups 至少需要包含 1 个加速卡组');
  }

  let estBytes = 256;
  for (const g of prof.spec?.acceleratorGroups ?? []) {
    if (!g.name) errors.push('acceleratorGroup.name 不能为空');
    if (!g.count || g.count < 1 || g.count > 64) {
      errors.push(`加速卡组 "${g.name || '?'}" 的 count 必须在 1..64 之间`);
    }
    if (g.fidelity === 'l2' && (g.vendor === 'metax' || g.vendor === 'kunlunxin')) {
      errors.push(`厂商 ${g.vendor} 当前为 Grade-D Schema 门禁，禁止启用 L2`);
    }
    estBytes = Math.max(estBytes, (g.count || 1) * 96);
  }

  return {
    valid: errors.length === 0,
    errors,
    worstCaseProtoBytes: estBytes,
    budgetLimitBytes: BUDGET_LIMIT_BYTES,
  };
}

export async function handleMockRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const method = (init?.method ?? 'GET').toUpperCase();
  const [pathname, queryStr = ''] = path.split('?');
  const params = new URLSearchParams(queryStr);
  const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : undefined;

  // Public endpoints
  if (pathname === '/ui-config.json' && method === 'GET') {
    const cfg: UIConfig = {
      authMode: state.authMode,
      clusterName: 'local-mock-preview-cluster',
      namespace: 'kmockgpu-system',
      version: 'v0.2.0-mock',
      allowPodDrain: true,
    };
    return clone(cfg) as T;
  }

  if (pathname === '/api/v1/auth/me' && method === 'GET') {
    const me: AuthMe = {
      authenticated: state.authMode === 'none' || state.authenticated,
      principal: state.authMode === 'none' ? 'mock-anonymous' : 'mock-preview-admin',
      authMode: state.authMode,
    };
    return clone(me) as T;
  }

  if (pathname === '/api/v1/auth/login' && method === 'POST') {
    const token = String(body?.token ?? '').trim();
    if (!token || (token !== MOCK_DEMO_TOKEN && token.length < 4)) {
      throw new MockAPIError(
        401,
        'UNAUTHORIZED',
        `无效 Token（本地预览可使用 ${MOCK_DEMO_TOKEN}）`,
      );
    }
    state.authenticated = true;
    return { authenticated: true } as T;
  }

  if (pathname === '/api/v1/auth/logout' && method === 'POST') {
    if (state.authMode === 'token') {
      state.authenticated = false;
    }
    return { authenticated: false } as T;
  }

  // Auth gate for /api/v1/*
  if (state.authMode === 'token' && !state.authenticated) {
    throw new MockAPIError(401, 'UNAUTHORIZED', '未登录或会话已过期');
  }

  if (pathname === '/api/v1/overview' && method === 'GET') {
    return clone(buildOverview()) as T;
  }

  if (pathname === '/api/v1/nodes' && method === 'GET') {
    return clone(state.nodes) as T;
  }

  if (pathname === '/api/v1/catalog/presets' && method === 'GET') {
    return clone(MOCK_PRESETS) as T;
  }

  // Node detail & actions
  const nodeMatch = /^\/api\/v1\/nodes\/([^/]+)$/.exec(pathname);
  if (nodeMatch && method === 'GET') {
    const nodeName = decodeURIComponent(nodeMatch[1]);
    const found = state.nodes.find((n) => n.name === nodeName);
    if (!found) throw new MockAPIError(404, 'NODE_NOT_FOUND', `节点 ${nodeName} 不存在`);
    return clone(found) as T;
  }

  const gpuCfgMatch = /^\/api\/v1\/nodes\/([^/]+)\/gpu-config$/.exec(pathname);
  if (gpuCfgMatch) {
    const nodeName = decodeURIComponent(gpuCfgMatch[1]);
    const node = state.nodes.find((n) => n.name === nodeName);
    if (!node) throw new MockAPIError(404, 'NODE_NOT_FOUND', `节点 ${nodeName} 不存在`);
    const dryRun = params.get('dryRun') === 'true';

    if (method === 'PUT') {
      const payload = (body ?? {}) as { profileRef?: string; groups?: GroupBuildRequest[] };
      if (dryRun) {
        return clone(runNodePreflight(node, payload, false)) as T;
      }
      return clone(applyNodeGPUConfig(node, payload)) as T;
    }

    if (method === 'DELETE') {
      if (dryRun) {
        return clone(runNodePreflight(node, {}, true)) as T;
      }
      const preflight = runNodePreflight(node, {}, true);
      if (!preflight.ok) {
        throw new MockAPIError(
          preflight.statusCode,
          'PREFLIGHT_FAILED',
          '存在活动 GPU Pod，无法移除节点 GPU 配置',
          preflight,
        );
      }
      const deletedPool = node.poolName || `node-${node.name}`;
      state.nodePools = state.nodePools.filter((p) => p.metadata.name !== deletedPool);
      node.phase = 'Idle';
      node.bindingMode = 'none';
      node.poolName = undefined;
      node.profileName = undefined;
      delete node.labels['kmockgpu.io/managed'];
      if (node.status) {
        node.status.phase = 'Idle';
        node.status.groups = [];
        node.status.devices = [];
        node.status.appliedProfileName = undefined;
        node.status.appliedProfileHash = undefined;
        node.status.desiredProfileHash = undefined;
        node.status.blockedReason = undefined;
        node.status.blockingPods = undefined;
      }
      recomputePoolMatches();
      recomputeFaultsOnDevices();
      emitEvent('node.config.deleted');
      const res: NodeGPUConfigDeleteResult = { nodeName: node.name, deletedPool };
      return res as T;
    }
  }

  const drainMatch = /^\/api\/v1\/nodes\/([^/]+)\/drain-mock-pods$/.exec(pathname);
  if (drainMatch && method === 'POST') {
    const nodeName = decodeURIComponent(drainMatch[1]);
    const node = state.nodes.find((n) => n.name === nodeName);
    if (!node) throw new MockAPIError(404, 'NODE_NOT_FOUND', `节点 ${nodeName} 不存在`);
    const evictedPods = (node.status?.allocations ?? []).map((a) => `${a.namespace}/${a.podName}`);
    if (node.status) {
      node.status.allocations = [];
      node.status.blockingPods = undefined;
      node.status.blockedReason = undefined;
      if (node.status.phase === 'Blocked') {
        node.status.phase = 'Active';
        node.phase = 'Active';
        node.status.appliedProfileHash = node.status.desiredProfileHash;
      }
      for (const dev of node.status.devices ?? []) {
        dev.allocatedMemoryBytes = 0;
        dev.availableMemoryBytes = dev.physicalMemoryBytes;
        dev.allocatedComputeBP = 0;
      }
    }
    emitEvent('node.drained');
    return { evictedPods } as T;
  }

  const overrideMatch = /^\/api\/v1\/nodes\/([^/]+)\/devices\/([^/]+)\/override$/.exec(pathname);
  if (overrideMatch) {
    const nodeName = decodeURIComponent(overrideMatch[1]);
    const devUID = decodeURIComponent(overrideMatch[2]);
    const node = state.nodes.find((n) => n.name === nodeName);
    if (!node || !node.status?.devices) {
      throw new MockAPIError(404, 'NODE_NOT_FOUND', `节点 ${nodeName} 不存在`);
    }
    const dev = node.status.devices.find((d) => d.uid === devUID);
    if (!dev) throw new MockAPIError(404, 'DEVICE_NOT_FOUND', `设备 ${devUID} 不存在`);

    if (method === 'PUT') {
      const temp = body?.temperatureMilliC as number | undefined;
      const power = body?.powerUsageMilliWatts as number | undefined;
      if (typeof temp === 'number') dev.temperatureMilliC = temp;
      if (typeof power === 'number') dev.powerUsageMilliWatts = power;
      dev.hasOverride = true;
      node.overrides = {
        ...(node.overrides ?? {}),
        [devUID]: {
          operationID: `mock-ov-${Date.now()}`,
          deviceUID: devUID,
          temperatureMilliC: temp,
          powerUsageMilliWatts: power,
        },
      };
      emitEvent('override.changed');
      return { deviceUID: devUID, applied: true } as T;
    }

    if (method === 'DELETE') {
      dev.hasOverride = false;
      dev.temperatureMilliC = 45000;
      dev.powerUsageMilliWatts = 140000;
      if (node.overrides) delete node.overrides[devUID];
      emitEvent('override.changed');
      return { deviceUID: devUID, deleted: true } as T;
    }
  }

  // Profiles
  if (pathname === '/api/v1/profiles' && method === 'GET') {
    return clone(state.profiles) as T;
  }
  if (pathname === '/api/v1/profiles/validate' && method === 'POST') {
    return validateProfilePayload(
      (body ?? {}) as { yaml?: string; profile?: MockAcceleratorProfile },
    ) as T;
  }
  if (pathname === '/api/v1/profiles' && method === 'POST') {
    const prof = body as unknown as MockAcceleratorProfile;
    const val = validateProfilePayload({ profile: prof });
    if (!val.valid) {
      throw new MockAPIError(422, 'INVALID_PROFILE', val.errors.join('；'));
    }
    if (state.profiles.some((p) => p.metadata.name === prof.metadata.name)) {
      throw new MockAPIError(409, 'ALREADY_EXISTS', `Profile "${prof.metadata.name}" 已存在`);
    }
    const created: MockAcceleratorProfile = {
      ...prof,
      metadata: {
        ...prof.metadata,
        labels: {
          ...(prof.metadata.labels ?? {}),
          'kmockgpu.io/managed-by': 'kmockgpu-console',
        },
      },
    };
    state.profiles.push(created);
    emitEvent('profile.changed');
    return clone(created) as T;
  }
  const profMatch = /^\/api\/v1\/profiles\/([^/]+)$/.exec(pathname);
  if (profMatch) {
    const name = decodeURIComponent(profMatch[1]);
    const idx = state.profiles.findIndex((p) => p.metadata.name === name);
    if (idx < 0) throw new MockAPIError(404, 'PROFILE_NOT_FOUND', `Profile "${name}" 不存在`);
    if (method === 'PUT') {
      const prof = body as unknown as MockAcceleratorProfile;
      const val = validateProfilePayload({ profile: prof });
      if (!val.valid) throw new MockAPIError(422, 'INVALID_PROFILE', val.errors.join('；'));
      state.profiles[idx] = { ...prof, metadata: { ...prof.metadata, name } };
      emitEvent('profile.changed');
      return clone(state.profiles[idx]) as T;
    }
    if (method === 'DELETE') {
      const inUseBy = state.nodePools.find((p) => p.spec.profileRef === name);
      if (inUseBy) {
        throw new MockAPIError(
          409,
          'PROFILE_IN_USE',
          `Profile "${name}" 仍被节点池 "${inUseBy.metadata.name}" 引用，无法删除`,
        );
      }
      state.profiles.splice(idx, 1);
      emitEvent('profile.changed');
      return { name, deleted: true } as T;
    }
  }

  // NodePools
  if (pathname === '/api/v1/node-pools' && method === 'GET') {
    recomputePoolMatches();
    return clone(state.nodePools) as T;
  }
  if (pathname === '/api/v1/node-pools/preview' && method === 'POST') {
    return clone(previewNodePool(body as unknown as MockNodePool)) as T;
  }
  if (pathname === '/api/v1/node-pools' && method === 'POST') {
    const pool = body as unknown as MockNodePool;
    if (state.nodePools.some((p) => p.metadata.name === pool.metadata.name)) {
      throw new MockAPIError(409, 'ALREADY_EXISTS', `节点池 "${pool.metadata.name}" 已存在`);
    }
    const prev = previewNodePool(pool);
    if (!prev.ok) {
      throw new MockAPIError(prev.statusCode, 'PREFLIGHT_FAILED', '节点池预检未通过', prev);
    }
    const created: MockNodePool = {
      ...pool,
      metadata: {
        ...pool.metadata,
        labels: {
          ...(pool.metadata.labels ?? {}),
          'kmockgpu.io/managed-by': 'kmockgpu-console',
        },
      },
    };
    state.nodePools.push(created);
    recomputePoolMatches();
    emitEvent('pool.changed');
    return clone(created) as T;
  }
  const poolMatch = /^\/api\/v1\/node-pools\/([^/]+)$/.exec(pathname);
  if (poolMatch) {
    const name = decodeURIComponent(poolMatch[1]);
    const idx = state.nodePools.findIndex((p) => p.metadata.name === name);
    if (idx < 0) throw new MockAPIError(404, 'POOL_NOT_FOUND', `节点池 "${name}" 不存在`);
    if (method === 'PUT') {
      const updated = body as unknown as MockNodePool;
      state.nodePools[idx] = { ...updated, metadata: { ...updated.metadata, name } };
      recomputePoolMatches();
      emitEvent('pool.changed');
      return clone(state.nodePools[idx]) as T;
    }
    if (method === 'DELETE') {
      state.nodePools.splice(idx, 1);
      recomputePoolMatches();
      emitEvent('pool.changed');
      return { name, deleted: true } as T;
    }
  }

  // FaultPolicies
  if (pathname === '/api/v1/fault-policies' && method === 'GET') {
    return clone(state.faultPolicies) as T;
  }
  if (pathname === '/api/v1/fault-policies' && method === 'POST') {
    const pol = body as unknown as MockFaultPolicy;
    if (!pol.metadata?.name) {
      throw new MockAPIError(422, 'INVALID_FAULT_POLICY', '故障策略名称不能为空');
    }
    if (state.faultPolicies.some((f) => f.metadata.name === pol.metadata.name)) {
      throw new MockAPIError(409, 'ALREADY_EXISTS', `故障策略 "${pol.metadata.name}" 已存在`);
    }
    const created: MockFaultPolicy = {
      ...pol,
      metadata: {
        ...pol.metadata,
        labels: {
          ...(pol.metadata.labels ?? {}),
          'kmockgpu.io/managed-by': 'kmockgpu-console',
        },
      },
    };
    state.faultPolicies.push(created);
    recomputeFaultsOnDevices();
    emitEvent('fault.changed');
    return clone(created) as T;
  }
  const faultMatch = /^\/api\/v1\/fault-policies\/([^/]+)$/.exec(pathname);
  if (faultMatch) {
    const name = decodeURIComponent(faultMatch[1]);
    const idx = state.faultPolicies.findIndex((f) => f.metadata.name === name);
    if (idx < 0) throw new MockAPIError(404, 'FAULT_NOT_FOUND', `故障策略 "${name}" 不存在`);
    if (method === 'PUT') {
      const updated = body as unknown as MockFaultPolicy;
      state.faultPolicies[idx] = { ...updated, metadata: { ...updated.metadata, name } };
      recomputeFaultsOnDevices();
      emitEvent('fault.changed');
      return clone(state.faultPolicies[idx]) as T;
    }
    if (method === 'DELETE') {
      state.faultPolicies.splice(idx, 1);
      recomputeFaultsOnDevices();
      emitEvent('fault.changed');
      return { name, deleted: true } as T;
    }
  }

  throw new MockAPIError(404, 'MOCK_ROUTE_NOT_FOUND', `未匹配的 Mock 接口：${method} ${pathname}`);
}
