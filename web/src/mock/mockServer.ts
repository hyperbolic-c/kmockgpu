import yaml from 'js-yaml';
import type {
  AuthMe,
  DeviceStatusSnapshot,
  DeviceTelemetryOverride,
  FaultType,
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
  VendorID,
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
const VALID_VENDORS = new Set<VendorID>(['nvidia', 'ascend', 'metax', 'kunlunxin']);
const VALID_FAULTS = new Set<FaultType>([
  'device_lost',
  'device_bus_absent',
  'driver_init_fail',
  'ecc_double_bit',
  'page_retirement',
  'contained_error',
]);
const CONSOLE_MANAGED_BY = 'kmockgpu-console';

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
  const preserveAuthenticated = authMode === undefined ? state.authenticated : targetAuth === 'none';
  state = createInitialMockState();
  state.authMode = targetAuth;
  state.authenticated = targetAuth === 'none' ? true : preserveAuthenticated;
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

function parseDryRunParam(params: URLSearchParams): boolean {
  const raw = params.get('dryRun');
  if (raw === null || raw === '' || raw === 'false' || raw === '0') {
    return false;
  }
  if (raw === 'true' || raw === '1') {
    return true;
  }
  throw new MockAPIError(
    400,
    'INVALID_QUERY_PARAM',
    `invalid dryRun value "${raw}" (expected true|false|1|0)`,
  );
}

function parseGoDurationMs(raw?: string): number | null {
  if (!raw || !raw.trim()) return null;
  const m = /^(\d+)(ms|s|m|h)$/.exec(raw.trim());
  if (!m) {
    throw new MockAPIError(
      422,
      'INVALID_FAULT_POLICY',
      `invalid duration "${raw}" (expected Go duration such as 30s, 10m, 1h)`,
    );
  }
  const n = Number(m[1]);
  if (n <= 0) {
    throw new MockAPIError(422, 'INVALID_FAULT_POLICY', 'duration must be positive');
  }
  switch (m[2]) {
    case 'ms':
      return n;
    case 's':
      return n * 1000;
    case 'm':
      return n * 60 * 1000;
    case 'h':
      return n * 60 * 60 * 1000;
    default:
      return null;
  }
}

function perNodePoolName(nodeName: string): string {
  return `node-${nodeName}`;
}

function perNodeProfileName(nodeName: string): string {
  return `node-${nodeName}`;
}

function isConsoleManaged(labels?: Record<string, string>): boolean {
  return labels?.['kmockgpu.io/managed-by'] === CONSOLE_MANAGED_BY;
}

function isOwnedPerNodeResource(
  meta: { labels?: Record<string, string>; annotations?: Record<string, string> },
  nodeName: string,
): boolean {
  if (!isConsoleManaged(meta.labels)) return false;
  if (meta.labels?.['kmockgpu.io/binding-mode'] !== 'per-node') return false;
  const target = meta.annotations?.['kmockgpu.io/target-node'] ?? meta.labels?.['kmockgpu.io/target-node'];
  return target === nodeName;
}

function matchesSelector(
  labels: Record<string, string>,
  selector?: Record<string, string>,
): boolean {
  if (!selector || Object.keys(selector).length === 0) return false;
  return Object.entries(selector).every(([k, v]) => labels[k] === v);
}

function matchesFaultNode(node: NodeDetail, pol: MockFaultPolicy): boolean {
  const hasNames = Array.isArray(pol.spec.nodeNames) && pol.spec.nodeNames.length > 0;
  const hasSel = Boolean(pol.spec.nodeSelector && Object.keys(pol.spec.nodeSelector).length > 0);
  if (!hasNames && !hasSel) return false;
  if (hasNames && !pol.spec.nodeNames!.includes(node.name)) return false;
  if (hasSel && !matchesSelector(node.labels, pol.spec.nodeSelector)) return false;
  return true;
}

function normalizeAndValidateProfile(prof: MockAcceleratorProfile): {
  normalized: MockAcceleratorProfile;
  errors: string[];
  worstCaseProtoBytes: number;
} {
  const errors: string[] = [];
  const normalized: MockAcceleratorProfile = clone(prof);

  if (!normalized.apiVersion) normalized.apiVersion = 'kmockgpu.io/v1alpha1';
  if (!normalized.kind) normalized.kind = 'MockAcceleratorProfile';
  if (!normalized.metadata?.name?.trim()) {
    errors.push('metadata.name 不能为空');
  }
  if (!normalized.spec) {
    errors.push('spec 不能为空');
    return { normalized, errors, worstCaseProtoBytes: 0 };
  }
  if (!normalized.spec.kernelLog) {
    normalized.spec.kernelLog = { mode: 'simulated', hostWriteAuthorized: false };
  }
  if (!Array.isArray(normalized.spec.acceleratorGroups) || normalized.spec.acceleratorGroups.length === 0) {
    errors.push('spec.acceleratorGroups 至少需要包含 1 个加速卡组');
    return { normalized, errors, worstCaseProtoBytes: 0 };
  }

  const seenNames = new Set<string>();
  const seenWholeCardResources = new Set<string>();
  let maxBytes = 256;

  for (const g of normalized.spec.acceleratorGroups) {
    if (!g.name?.trim()) {
      errors.push('acceleratorGroup.name 不能为空');
    } else if (seenNames.has(g.name)) {
      errors.push(`加速卡组名称 "${g.name}" 重复`);
    } else {
      seenNames.add(g.name);
    }

    if (!g.fidelity) {
      g.fidelity = 'l1';
    }
    if (g.fidelity !== 'l1' && g.fidelity !== 'l2') {
      errors.push(`加速卡组 "${g.name || '?'}" 的 fidelity "${String(g.fidelity)}" 非法（仅允许 l1|l2）`);
    }
    if (!VALID_VENDORS.has(g.vendor)) {
      errors.push(`加速卡组 "${g.name || '?'}" 的 vendor "${String(g.vendor)}" 不受支持`);
    }
    if (g.fidelity === 'l2' && (g.vendor === 'metax' || g.vendor === 'kunlunxin')) {
      errors.push(`厂商 ${g.vendor} 当前为 Grade-D Schema 门禁，禁止启用 L2`);
    }
    if (!Number.isInteger(g.count) || g.count < 1 || g.count > 64) {
      errors.push(`加速卡组 "${g.name || '?'}" 的 count 必须为 1..64 的整数`);
    }
    if (!g.model?.trim()) {
      errors.push(`加速卡组 "${g.name || '?'}" 缺少 model`);
    }
    const memBytes = g.resources?.physical?.memoryBytes ?? 0;
    if (memBytes <= 0) {
      errors.push(`加速卡组 "${g.name || '?'}" 必须指定大于 0 的 resources.physical.memoryBytes`);
    }

    const preset = MOCK_PRESETS.find((p) => p.vendor === g.vendor);
    const resKey = g.dra?.driverName ?? preset?.wholeCardResource ?? `${g.vendor}/gpu`;
    if (!g.dra && seenWholeCardResources.has(resKey)) {
      errors.push(`同节点存在多个加速卡组发布同一资源 "${resKey}"（OwnershipPlan 冲突）`);
    }
    if (!g.dra) seenWholeCardResources.add(resKey);

    let units = Math.max(1, g.count || 1);
    if (g.hami?.enabled) {
      const memMiB = Math.max(1, Math.floor(memBytes / (1024 * 1024)));
      if (g.vendor === 'ascend' || g.vendor === 'kunlunxin') {
        const factor = Math.max(1, Math.ceil((units * memMiB) / 70000));
        units = Math.ceil((units * memMiB) / factor);
      } else {
        units = units * 4;
      }
    }
    const est = units * 48;
    if (est > maxBytes) maxBytes = est;
  }

  return { normalized, errors, worstCaseProtoBytes: maxBytes };
}

function buildProfileFromGroups(
  profileName: string,
  nodeName: string,
  reqGroups: GroupBuildRequest[],
  randomSeed?: number,
): MockAcceleratorProfile {
  const baseCounts: Record<string, number> = {};
  const usedNames = new Set<string>();
  const groups: MockAcceleratorProfile['spec']['acceleratorGroups'] = [];

  for (const gr of reqGroups) {
    const preset = MOCK_PRESETS.find((p) => p.id === gr.presetID);
    if (!preset) {
      throw new MockAPIError(422, 'INVALID_PRESET_GROUP', `unknown preset "${gr.presetID}"`);
    }
    if (gr.count < 0 || gr.count > 64) {
      throw new MockAPIError(422, 'INVALID_PRESET_GROUP', `invalid count ${gr.count}`);
    }
    const count = gr.count === 0 ? preset.defaultCount : gr.count;
    const mode = gr.mode || 'whole-card';
    const fidelity = gr.fidelity || 'l1';
    if (fidelity !== 'l1' && fidelity !== 'l2') {
      throw new MockAPIError(422, 'INVALID_PRESET_GROUP', `invalid fidelity "${String(fidelity)}"`);
    }
    if (fidelity === 'l2' && !preset.l2Supported) {
      throw new MockAPIError(
        422,
        'INVALID_PRESET_GROUP',
        `preset "${preset.id}" does not support L2 fidelity: ${preset.l2Note ?? ''}`,
      );
    }

    const baseName = gr.groupName?.trim() || `${preset.id}-${mode}-pool`;
    let idx = baseCounts[baseName] ?? 0;
    let candidate = idx > 0 ? `${baseName}-${idx}` : baseName;
    while (usedNames.has(candidate)) {
      idx++;
      candidate = `${baseName}-${idx}`;
    }
    baseCounts[baseName] = idx;
    usedNames.add(candidate);

    groups.push({
      name: candidate,
      vendor: preset.vendor,
      fidelity,
      model: preset.model,
      driverVersion: preset.driverVersion,
      count,
      resources: {
        physical: {
          memoryBytes: preset.memoryBytes,
          powerLimitMilliWatts: preset.powerLimitMilliWatts,
        },
      },
      hami: mode === 'hami' ? { enabled: true } : undefined,
      dra: mode === 'dra' ? { driverName: preset.draDriverName } : undefined,
    });
  }

  return {
    apiVersion: 'kmockgpu.io/v1alpha1',
    kind: 'MockAcceleratorProfile',
    metadata: {
      name: profileName,
      labels: {
        'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
        'kmockgpu.io/binding-mode': 'per-node',
        'kmockgpu.io/target-node': nodeName,
      },
      annotations: {
        'kmockgpu.io/target-node': nodeName,
      },
    },
    spec: {
      randomSeed,
      kernelLog: { mode: 'simulated', hostWriteAuthorized: false },
      acceleratorGroups: groups,
    },
  };
}

function runPreflight(params: {
  proposedProfile?: MockAcceleratorProfile;
  proposedPool?: MockNodePool;
  removingPoolName?: string;
  removingNodeName?: string;
  additionalAffectedNodes?: string[];
  checkCapabilitiesOnAll?: boolean;
  requireOnlineStatus?: boolean;
}): PreflightResult {
  const checks: PreflightCheck[] = [];
  let ok = true;
  let statusCode = 200;
  let worstCaseProtoBytes = 0;

  if (params.proposedProfile) {
    const val = normalizeAndValidateProfile(params.proposedProfile);
    worstCaseProtoBytes = val.worstCaseProtoBytes;
    if (val.errors.length > 0) {
      return {
        ok: false,
        statusCode: 422,
        checks: [
          {
            name: 'schema',
            passed: false,
            code: 'INVALID_PROFILE',
            message: val.errors.join('；'),
          },
        ],
        worstCaseProtoBytes,
        budgetLimitBytes: BUDGET_LIMIT_BYTES,
        requiresDrain: false,
      };
    }
  }

  if (params.proposedPool) {
    if (!params.proposedPool.metadata?.name?.trim()) {
      return {
        ok: false,
        statusCode: 422,
        checks: [
          {
            name: 'schema',
            passed: false,
            code: 'INVALID_POOL',
            message: 'MockNodePool metadata.name 不能为空',
          },
        ],
        worstCaseProtoBytes,
        budgetLimitBytes: BUDGET_LIMIT_BYTES,
        requiresDrain: false,
      };
    }
    if (
      !params.proposedPool.spec?.nodeSelector ||
      Object.keys(params.proposedPool.spec.nodeSelector).length === 0
    ) {
      return {
        ok: false,
        statusCode: 422,
        checks: [
          {
            name: 'schema',
            passed: false,
            code: 'INVALID_POOL',
            message: 'MockNodePool spec.nodeSelector 不能为空',
          },
        ],
        worstCaseProtoBytes,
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

  if (params.proposedProfile) {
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
        message: `估算最坏态 ListAndWatch 体积 ${worstCaseProtoBytes} B <= 3 MiB 预算 (Mock 近似估算)`,
      });
    }
  }

  // Candidate active pools
  const candidatePools: MockNodePool[] = [];
  let replaced = false;
  for (const p of state.nodePools) {
    if (params.proposedPool && p.metadata.name === params.proposedPool.metadata.name) {
      candidatePools.push(params.proposedPool);
      replaced = true;
      continue;
    }
    if (params.removingPoolName && p.metadata.name === params.removingPoolName) {
      continue;
    }
    candidatePools.push(p);
  }
  if (params.proposedPool && !replaced) {
    candidatePools.push(params.proposedPool);
  }

  const matchesByNode: Record<string, string[]> = {};
  const matchedSet = new Set<string>();
  for (const n of state.nodes) {
    for (const p of candidatePools) {
      if (p.spec.paused) continue;
      if (matchesSelector(n.labels, p.spec.nodeSelector)) {
        if (!matchesByNode[n.name]) matchesByNode[n.name] = [];
        matchesByNode[n.name].push(p.metadata.name);
        if (params.proposedPool && p.metadata.name === params.proposedPool.metadata.name) {
          matchedSet.add(n.name);
        }
      }
    }
  }

  const affectedSet = new Set<string>(matchedSet);
  for (const extra of params.additionalAffectedNodes ?? []) {
    if (extra) affectedSet.add(extra);
  }
  if (params.removingNodeName) affectedSet.add(params.removingNodeName);

  const matchedNodes = Array.from(matchedSet).sort();
  const affectedNodes = Array.from(affectedSet).sort();

  const conflictedNodes: NodeConflict[] = [];
  if (params.proposedPool && !params.proposedPool.spec.paused) {
    for (const n of state.nodes) {
      const owners = matchesByNode[n.name] ?? [];
      if (owners.length > 1 && owners.includes(params.proposedPool.metadata.name)) {
        conflictedNodes.push({ nodeName: n.name, pools: [...owners].sort() });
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
      message: `检测到 ${conflictedNodes.length} 台节点存在节点池重叠冲突`,
    });
  } else {
    checks.push({
      name: 'pool_overlap',
      passed: true,
      message: `无节点池重叠冲突（影响 ${affectedNodes.length} 台节点）`,
    });
  }

  const capTargets = params.checkCapabilitiesOnAll ? affectedNodes : matchedNodes;
  if (params.proposedProfile && capTargets.length > 0) {
    const needsL2 = params.proposedProfile.spec.acceleratorGroups.some((g) => g.fidelity === 'l2');
    const needsDRA = params.proposedProfile.spec.acceleratorGroups.some((g) => Boolean(g.dra));
    const needsHAMi = params.proposedProfile.spec.acceleratorGroups.some((g) => Boolean(g.hami?.enabled));
    const capErrs: string[] = [];

    for (const nodeName of capTargets) {
      const node = state.nodes.find((n) => n.name === nodeName);
      if (!node || !node.agentOnline || !node.status) {
        if (params.requireOnlineStatus) {
          capErrs.push(`节点 ${nodeName} Agent 离线或心跳超时 (Fail-Closed)`);
        }
        continue;
      }
      if (needsL2 && !node.status.capabilities.l2Supported) {
        capErrs.push(
          `节点 ${nodeName} 不支持 L2 保真层：${node.status.capabilities.l2RejectReason ?? '无 NRI'}`,
        );
      }
      if (needsDRA && !node.status.capabilities.draEnabled) {
        capErrs.push(`节点 ${nodeName} 未开启 DRA (--enable-dra=true)`);
      }
      if (needsHAMi && !node.status.capabilities.hamiSupported) {
        capErrs.push(`节点 ${nodeName} 未开启 HAMi Pod 协调权限`);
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
        message: '所有目标节点满足 L1/L2、HAMi 与 DRA 能力要求',
      });
    }
  }

  const blockingPods: NonNullable<PreflightResult['blockingPods']> = [];
  for (const nodeName of affectedNodes) {
    const node = state.nodes.find((n) => n.name === nodeName);
    for (const alloc of node?.status?.allocations ?? []) {
      blockingPods.push({
        podUID: alloc.podUID,
        namespace: alloc.namespace,
        podName: alloc.podName,
        containerName: alloc.containerName,
        devices: alloc.entries.map((e) => e.deviceUID),
      });
    }
  }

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
    matchedNodes,
    conflictedNodes: conflictedNodes.length > 0 ? conflictedNodes : undefined,
    blockingPods: blockingPods.length > 0 ? blockingPods : undefined,
    requiresDrain: blockingPods.length > 0,
  };
}

function applyProfileToNode(
  node: NodeDetail,
  pool: MockNodePool,
  prof: MockAcceleratorProfile,
) {
  if (!node.agentOnline || !node.status) return;
  const devicesSnap: DeviceStatusSnapshot[] = [];
  const groupsSnap: GroupStatusSnapshot[] = [];
  let idxOffset = 0;

  for (const g of prof.spec.acceleratorGroups) {
    const memBytes = g.resources?.physical?.memoryBytes ?? 32 * 1024 * 1024 * 1024;
    const preset = MOCK_PRESETS.find((p) => p.vendor === g.vendor);
    const devs = makeMockDevices({
      nodeName: node.name,
      groupName: g.name,
      vendor: g.vendor,
      model: g.model,
      count: g.count,
      memoryBytes: memBytes,
      startIndex: idxOffset,
    });
    for (const d of devs) {
      state.deviceBaselines[d.uid] = {
        temperatureMilliC: d.temperatureMilliC,
        powerUsageMilliWatts: d.powerUsageMilliWatts,
      };
    }
    idxOffset += g.count;
    devicesSnap.push(...devs);
    groupsSnap.push({
      name: g.name,
      vendor: g.vendor,
      model: g.model,
      fidelity: g.fidelity ?? 'l1',
      allocationEngine: g.dra ? 'dra' : 'device-plugin',
      hamiEnabled: Boolean(g.hami?.enabled),
      draEnabled: Boolean(g.dra),
      count: g.count,
      healthyCount: g.count,
      resourceNames: [g.dra?.driverName ?? preset?.wholeCardResource ?? `${g.vendor}/gpu`],
    });
  }

  const now = new Date().toISOString();
  const hash = `sha256:mock${Date.now().toString(16)}`;
  node.phase = 'Active';
  node.poolName = pool.metadata.name;
  node.profileName = prof.metadata.name;
  node.bindingMode =
    pool.metadata.labels?.['kmockgpu.io/binding-mode'] === 'per-node' ? 'per-node' : 'node-pool';
  node.managedBy = pool.metadata.labels?.['kmockgpu.io/managed-by'] ?? 'external';
  node.labels['kmockgpu.io/managed'] = 'true';
  node.status.phase = 'Active';
  node.status.revision = (node.status.revision ?? 0) + 1;
  node.status.appliedProfileName = prof.metadata.name;
  node.status.appliedProfileHash = hash;
  node.status.desiredProfileHash = hash;
  node.status.blockedReason = undefined;
  node.status.blockingPods = undefined;
  node.status.groups = groupsSnap;
  node.status.devices = devicesSnap;
  node.status.updatedAt = now;
  node.status.heartbeatAt = now;
}

function clearNodeToIdle(node: NodeDetail) {
  node.poolName = undefined;
  node.profileName = undefined;
  node.bindingMode = 'none';
  node.managedBy = undefined;
  delete node.labels['kmockgpu.io/managed'];
  node.overrides = undefined;
  if (!node.agentOnline || !node.status) return;
  node.phase = 'Idle';
  node.status.phase = 'Idle';
  node.status.groups = [];
  node.status.devices = [];
  node.status.appliedProfileName = undefined;
  node.status.appliedProfileHash = undefined;
  node.status.desiredProfileHash = undefined;
  node.status.blockedReason = undefined;
  node.status.blockingPods = undefined;
  node.status.updatedAt = new Date().toISOString();
  node.status.heartbeatAt = node.status.updatedAt;
}

function expireOverridesAndFaults(nowMs = Date.now()) {
  // Expire telemetry overrides
  for (const node of state.nodes) {
    if (!node.overrides || !node.status?.devices) continue;
    for (const [uid, ov] of Object.entries(node.overrides)) {
      if (ov.expiresAt && Date.parse(ov.expiresAt) <= nowMs) {
        delete node.overrides[uid];
        const dev = node.status.devices.find((d) => d.uid === uid);
        if (dev) {
          const base = state.deviceBaselines[uid];
          dev.hasOverride = false;
          if (base) {
            dev.temperatureMilliC = base.temperatureMilliC;
            dev.powerUsageMilliWatts = base.powerUsageMilliWatts;
          }
        }
      }
    }
  }

  // Expire fault policies whose duration elapsed
  let faultChanged = false;
  for (const pol of state.faultPolicies) {
    const expMs = state.faultExpiryMs[pol.metadata.name];
    if (pol.spec.enabled && expMs && expMs <= nowMs) {
      pol.spec.enabled = false;
      pol.status = { phase: 'Expired', activeNodes: [], appliedFaults: [] };
      faultChanged = true;
    }
  }
  if (faultChanged) {
    recomputeFaultsOnDevices();
  }
}

function recomputePoolMatches() {
  for (const pool of state.nodePools) {
    const matched = state.nodes
      .filter((n) => matchesSelector(n.labels, pool.spec.nodeSelector))
      .map((n) => n.name);
    const conflicted: string[] = [];
    if (!pool.spec.paused) {
      for (const nodeName of matched) {
        const node = state.nodes.find((n) => n.name === nodeName)!;
        const overlapping = state.nodePools.filter(
          (other) =>
            !other.spec.paused &&
            other.metadata.name !== pool.metadata.name &&
            matchesSelector(node.labels, other.spec.nodeSelector),
        );
        if (overlapping.length > 0) {
          conflicted.push(nodeName);
        }
      }
    }
    const synced = pool.spec.paused
      ? []
      : matched.filter((m) => {
          if (conflicted.includes(m)) return false;
          const node = state.nodes.find((n) => n.name === m);
          return Boolean(node?.agentOnline && node.poolName === pool.metadata.name);
        });
    pool.status = {
      matchedNodes: matched,
      syncedNodes: synced,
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
    if (pol.status?.phase === 'Expired' && !pol.spec.enabled) {
      continue;
    }
    const applied: NonNullable<NonNullable<MockFaultPolicy['status']>['appliedFaults']> = [];
    const activeNodes = new Set<string>();

    if (pol.spec.enabled && pol.spec.action !== 'clear') {
      for (const node of state.nodes) {
        if (!node.status?.devices) continue;
        if (!matchesFaultNode(node, pol)) continue;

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
            pol.spec.faultType === 'ecc_double_bit' ||
            pol.spec.faultType === 'contained_error'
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

function validateFaultPolicy(pol: MockFaultPolicy) {
  if (!pol.metadata?.name?.trim()) {
    throw new MockAPIError(422, 'INVALID_FAULT_POLICY', '故障策略名称不能为空');
  }
  const hasNames = Array.isArray(pol.spec?.nodeNames) && pol.spec.nodeNames.length > 0;
  const hasSel = Boolean(pol.spec?.nodeSelector && Object.keys(pol.spec.nodeSelector).length > 0);
  if (!hasNames && !hasSel) {
    throw new MockAPIError(
      422,
      'INVALID_FAULT_POLICY',
      'spec.nodeNames 或 spec.nodeSelector 至少指定一个（禁止全集群通配）',
    );
  }
  const ds = pol.spec?.deviceSelector;
  if (
    !ds ||
    (!ds.vendor && !ds.groupName && !ds.deviceUID && (!ds.slotKeys || ds.slotKeys.length === 0))
  ) {
    throw new MockAPIError(422, 'INVALID_FAULT_POLICY', 'spec.deviceSelector 不能为空');
  }
  if (!VALID_FAULTS.has(pol.spec?.faultType)) {
    throw new MockAPIError(
      422,
      'INVALID_FAULT_POLICY',
      `不支持的故障类型 "${String(pol.spec?.faultType)}"`,
    );
  }
  parseGoDurationMs(pol.spec.duration);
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

export async function handleMockRequest<T>(path: string, init?: RequestInit): Promise<T> {
  expireOverridesAndFaults();

  const method = (init?.method ?? 'GET').toUpperCase();
  const [pathname, queryStr = ''] = path.split('?');
  const params = new URLSearchParams(queryStr);
  const adopt = params.get('adopt') === 'true';

  let body: Record<string, unknown> | undefined;
  if (init?.body !== undefined && init?.body !== null) {
    try {
      body = JSON.parse(String(init.body)) as Record<string, unknown>;
    } catch {
      throw new MockAPIError(400, 'INVALID_JSON', 'invalid JSON request body');
    }
  }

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
    const authed = state.authMode === 'none' || state.authenticated;
    const me: AuthMe = {
      authenticated: authed,
      principal: authed
        ? state.authMode === 'none'
          ? 'anonymous-local-dev'
          : 'admin-session'
        : '',
      authMode: state.authMode,
    };
    return clone(me) as T;
  }

  if (pathname === '/api/v1/auth/login' && method === 'POST') {
    if (state.authMode === 'none') {
      return { authenticated: true, authMode: 'none' } as T;
    }
    const token = String(body?.token ?? '').trim();
    if (token !== MOCK_DEMO_TOKEN) {
      throw new MockAPIError(
        401,
        'INVALID_CREDENTIALS',
        `invalid access token（本地预览口令：${MOCK_DEMO_TOKEN}）`,
      );
    }
    state.authenticated = true;
    const expiresAt = new Date(Date.now() + 12 * 60 * 60 * 1000).toISOString();
    return { authenticated: true, authMode: state.authMode, expiresAt } as T;
  }

  if (pathname === '/api/v1/auth/logout' && method === 'POST') {
    if (state.authMode === 'token') {
      state.authenticated = false;
    }
    return { authenticated: false } as T;
  }

  // Auth gate
  if (state.authMode === 'token' && !state.authenticated) {
    throw new MockAPIError(401, 'UNAUTHORIZED', 'authentication required');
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
    if (!found) throw new MockAPIError(404, 'NODE_NOT_FOUND', `node "${nodeName}" not found`);
    return clone(found) as T;
  }

  const gpuCfgMatch = /^\/api\/v1\/nodes\/([^/]+)\/gpu-config$/.exec(pathname);
  if (gpuCfgMatch) {
    const dryRun = parseDryRunParam(params);
    const nodeName = decodeURIComponent(gpuCfgMatch[1]);
    const node = state.nodes.find((n) => n.name === nodeName);
    if (!node) throw new MockAPIError(404, 'NODE_NOT_FOUND', `node "${nodeName}" not found`);

    const pPoolName = perNodePoolName(nodeName);
    const pProfName = perNodeProfileName(nodeName);

    if (method === 'PUT') {
      const payload = (body ?? {}) as {
        profileRef?: string;
        groups?: GroupBuildRequest[];
        randomSeed?: number;
      };
      if (payload.profileRef && payload.groups && payload.groups.length > 0) {
        throw new MockAPIError(422, 'AMBIGUOUS_CONFIG', 'specify either profileRef or groups, not both');
      }
      if (!payload.profileRef && (!payload.groups || payload.groups.length === 0)) {
        throw new MockAPIError(
          422,
          'EMPTY_GROUPS',
          'either profileRef or at least one accelerator group is required',
        );
      }

      const existingPool = state.nodePools.find((p) => p.metadata.name === pPoolName);
      if (existingPool && !isOwnedPerNodeResource(existingPool.metadata, nodeName)) {
        throw new MockAPIError(
          409,
          'OWNERSHIP_CONFLICT',
          `existing MockNodePool "${pPoolName}" is not a console per-node binding for "${nodeName}"`,
        );
      }

      let profileToUse: MockAcceleratorProfile;
      let createOrUpdateOwnedProfile = false;
      if (payload.profileRef) {
        const foundProf = state.profiles.find((p) => p.metadata.name === payload.profileRef);
        if (!foundProf) {
          throw new MockAPIError(404, 'PROFILE_NOT_FOUND', `profile "${payload.profileRef}" not found`);
        }
        profileToUse = foundProf;
      } else {
        const existingProf = state.profiles.find((p) => p.metadata.name === pProfName);
        if (existingProf && !isOwnedPerNodeResource(existingProf.metadata, nodeName)) {
          throw new MockAPIError(
            409,
            'OWNERSHIP_CONFLICT',
            `existing MockAcceleratorProfile "${pProfName}" is not a console per-node profile for "${nodeName}"`,
          );
        }
        profileToUse = buildProfileFromGroups(pProfName, nodeName, payload.groups!, payload.randomSeed);
        createOrUpdateOwnedProfile = true;
      }

      const proposedPool: MockNodePool = {
        apiVersion: 'kmockgpu.io/v1alpha1',
        kind: 'MockNodePool',
        metadata: {
          name: pPoolName,
          labels: {
            'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
            'kmockgpu.io/binding-mode': 'per-node',
            'kmockgpu.io/target-node': nodeName,
          },
          annotations: { 'kmockgpu.io/target-node': nodeName },
        },
        spec: {
          nodeSelector: { 'kubernetes.io/hostname': node.labels['kubernetes.io/hostname'] ?? nodeName },
          profileRef: profileToUse.metadata.name,
          paused: false,
        },
      };

      const preflight = runPreflight({
        proposedProfile: profileToUse,
        proposedPool,
        requireOnlineStatus: true,
      });
      if (dryRun) {
        return clone(preflight) as T;
      }
      if (!preflight.ok) {
        throw new MockAPIError(
          preflight.statusCode,
          'PREFLIGHT_FAILED',
          'configuration failed preflight checks',
          preflight,
        );
      }

      if (createOrUpdateOwnedProfile) {
        const pIdx = state.profiles.findIndex((p) => p.metadata.name === pProfName);
        if (pIdx >= 0) state.profiles[pIdx] = profileToUse;
        else state.profiles.push(profileToUse);
      }

      const poolIdx = state.nodePools.findIndex((p) => p.metadata.name === pPoolName);
      if (poolIdx >= 0) state.nodePools[poolIdx] = proposedPool;
      else state.nodePools.push(proposedPool);

      applyProfileToNode(node, proposedPool, profileToUse);
      recomputePoolMatches();
      recomputeFaultsOnDevices();
      emitEvent('node.config.updated');

      const res: NodeGPUConfigApplyResult = {
        nodeName,
        poolName: pPoolName,
        profileName: profileToUse.metadata.name,
        preflight,
      };
      return clone(res) as T;
    }

    if (method === 'DELETE') {
      const existingPool = state.nodePools.find((p) => p.metadata.name === pPoolName);
      if (!existingPool) {
        throw new MockAPIError(
          404,
          'POOL_NOT_FOUND',
          `no console per-node GPU config found for node "${nodeName}"`,
        );
      }
      if (!isOwnedPerNodeResource(existingPool.metadata, nodeName)) {
        throw new MockAPIError(
          409,
          'OWNERSHIP_CONFLICT',
          `refusing to delete MockNodePool "${pPoolName}" not owned as per-node binding for "${nodeName}"`,
        );
      }

      const preflight = runPreflight({
        removingPoolName: pPoolName,
        removingNodeName: nodeName,
      });
      if (dryRun) {
        return clone(preflight) as T;
      }
      if (!preflight.ok) {
        throw new MockAPIError(
          preflight.statusCode,
          'PREFLIGHT_FAILED',
          'cannot remove GPU config while active GPU Pods remain',
          preflight,
        );
      }

      state.nodePools = state.nodePools.filter((p) => p.metadata.name !== pPoolName);
      // Garbage-collect owned per-node profile if unreferenced by any remaining pool
      const ownedProfIdx = state.profiles.findIndex(
        (p) => p.metadata.name === pProfName && isOwnedPerNodeResource(p.metadata, nodeName),
      );
      if (ownedProfIdx >= 0 && !state.nodePools.some((p) => p.spec.profileRef === pProfName)) {
        state.profiles.splice(ownedProfIdx, 1);
      }
      clearNodeToIdle(node);
      recomputePoolMatches();
      recomputeFaultsOnDevices();
      emitEvent('node.config.deleted');

      const res: NodeGPUConfigDeleteResult = { nodeName, deletedPool: pPoolName };
      return res as T;
    }
  }

  const drainMatch = /^\/api\/v1\/nodes\/([^/]+)\/drain-mock-pods$/.exec(pathname);
  if (drainMatch && method === 'POST') {
    const nodeName = decodeURIComponent(drainMatch[1]);
    const node = state.nodes.find((n) => n.name === nodeName);
    if (!node) throw new MockAPIError(404, 'NODE_NOT_FOUND', `node "${nodeName}" not found`);
    if (!node.agentOnline || !node.status) {
      throw new MockAPIError(409, 'AGENT_OFFLINE', `node "${nodeName}" agent status is offline`);
    }

    const evictedPods: string[] = [];
    const skippedPods: Array<{ target: string; reason: string }> = [];
    const failedPods: Array<{ target: string; error: string }> = [];
    const remainingAllocs: NonNullable<typeof node.status.allocations> = [];
    const freedUIDs = new Set<string>();

    for (const a of node.status.allocations ?? []) {
      if (a.source === 'dra' || !a.namespace || !a.podName || !a.podUID) {
        skippedPods.push({
          target: `${a.namespace}/${a.podName}`,
          reason: 'unresolved or DRA claim allocation cannot be evicted directly by claim name',
        });
        remainingAllocs.push(a);
        continue;
      }
      evictedPods.push(`${a.namespace}/${a.podName}`);
      for (const e of a.entries) {
        freedUIDs.add(e.deviceUID);
      }
    }

    node.status.allocations = remainingAllocs;
    const remainingUIDs = new Set<string>();
    for (const a of remainingAllocs) {
      for (const e of a.entries) remainingUIDs.add(e.deviceUID);
    }
    for (const dev of node.status.devices ?? []) {
      if (freedUIDs.has(dev.uid) && !remainingUIDs.has(dev.uid)) {
        dev.allocatedMemoryBytes = 0;
        dev.availableMemoryBytes = dev.physicalMemoryBytes;
        dev.allocatedComputeBP = 0;
      }
    }

    if (remainingAllocs.length === 0) {
      node.status.blockingPods = undefined;
      node.status.blockedReason = undefined;
      if (node.status.phase === 'Blocked') {
        node.status.phase = 'Active';
        node.phase = 'Active';
        node.status.appliedProfileHash = node.status.desiredProfileHash;
      }
    }

    emitEvent('node.drained');
    return { nodeName, evictedPods, skippedPods, failedPods } as T;
  }

  const overrideMatch = /^\/api\/v1\/nodes\/([^/]+)\/devices\/([^/]+)\/override$/.exec(pathname);
  if (overrideMatch) {
    const nodeName = decodeURIComponent(overrideMatch[1]);
    const devUID = decodeURIComponent(overrideMatch[2]);
    const node = state.nodes.find((n) => n.name === nodeName);
    if (!node || !node.status?.devices) {
      throw new MockAPIError(404, 'NODE_NOT_FOUND', `node "${nodeName}" not found`);
    }
    const dev = node.status.devices.find((d) => d.uid === devUID);
    if (!dev) throw new MockAPIError(404, 'DEVICE_NOT_FOUND', `device "${devUID}" not found`);

    if (method === 'PUT') {
      const temp = body?.temperatureMilliC as number | undefined;
      const power = body?.powerUsageMilliWatts as number | undefined;
      const memUsed = body?.memoryUsedBytes as number | undefined;
      const computeBP = body?.computeUtilBP as number | undefined;
      const ttlSeconds = body?.ttlSeconds as number | undefined;
      if (
        temp === undefined &&
        power === undefined &&
        memUsed === undefined &&
        computeBP === undefined
      ) {
        throw new MockAPIError(
          422,
          'EMPTY_OVERRIDE',
          'at least one override metric must be specified',
        );
      }
      if (typeof temp === 'number') dev.temperatureMilliC = temp;
      if (typeof power === 'number') dev.powerUsageMilliWatts = power;
      dev.hasOverride = true;

      const ov: DeviceTelemetryOverride = {
        operationID: `mock-ov-${Date.now()}`,
        deviceUID: devUID,
        temperatureMilliC: temp,
        powerUsageMilliWatts: power,
        memoryUsedBytes: memUsed,
        computeUtilBP: computeBP,
        expiresAt:
          typeof ttlSeconds === 'number' && ttlSeconds > 0
            ? new Date(Date.now() + ttlSeconds * 1000).toISOString()
            : undefined,
      };
      node.overrides = { ...(node.overrides ?? {}), [devUID]: ov };
      emitEvent('override.changed');
      return clone(ov) as T;
    }

    if (method === 'DELETE') {
      dev.hasOverride = false;
      const base = state.deviceBaselines[devUID];
      if (base) {
        dev.temperatureMilliC = base.temperatureMilliC;
        dev.powerUsageMilliWatts = base.powerUsageMilliWatts;
      }
      if (node.overrides) delete node.overrides[devUID];
      emitEvent('override.changed');
      return { nodeName, deviceUID: devUID, deleted: true } as T;
    }
  }

  // Profiles
  if (pathname === '/api/v1/profiles' && method === 'GET') {
    return clone(state.profiles) as T;
  }
  if (pathname === '/api/v1/profiles/validate' && method === 'POST') {
    const payload = (body ?? {}) as { yaml?: string; profile?: MockAcceleratorProfile };
    let prof: MockAcceleratorProfile | null = payload.profile ?? null;
    if (payload.yaml !== undefined) {
      try {
        prof = yaml.load(payload.yaml) as MockAcceleratorProfile;
      } catch (e) {
        const res: ProfileValidationResult = {
          valid: false,
          errors: [`YAML 解析失败：${e instanceof Error ? e.message : String(e)}`],
          worstCaseProtoBytes: 0,
          budgetLimitBytes: BUDGET_LIMIT_BYTES,
        };
        return res as T;
      }
    }
    if (!prof || typeof prof !== 'object') {
      const res: ProfileValidationResult = {
        valid: false,
        errors: ['Profile 内容为空或格式无效'],
        worstCaseProtoBytes: 0,
        budgetLimitBytes: BUDGET_LIMIT_BYTES,
      };
      return res as T;
    }
    const val = normalizeAndValidateProfile(prof);
    const res: ProfileValidationResult = {
      valid: val.errors.length === 0 && val.worstCaseProtoBytes <= BUDGET_LIMIT_BYTES,
      errors:
        val.worstCaseProtoBytes > BUDGET_LIMIT_BYTES
          ? [...val.errors, 'ListAndWatch 预算超限']
          : val.errors,
      worstCaseProtoBytes: val.worstCaseProtoBytes,
      budgetLimitBytes: BUDGET_LIMIT_BYTES,
    };
    return res as T;
  }
  if (pathname === '/api/v1/profiles' && method === 'POST') {
    const dryRun = parseDryRunParam(params);
    const val = normalizeAndValidateProfile(body as unknown as MockAcceleratorProfile);
    if (val.errors.length > 0) {
      throw new MockAPIError(422, 'INVALID_PROFILE', val.errors.join('；'));
    }
    const preflight = runPreflight({ proposedProfile: val.normalized });
    if (dryRun) {
      return clone(preflight) as T;
    }
    if (!preflight.ok) {
      throw new MockAPIError(preflight.statusCode, 'PREFLIGHT_FAILED', 'profile preflight failed', preflight);
    }
    if (state.profiles.some((p) => p.metadata.name === val.normalized.metadata.name)) {
      throw new MockAPIError(409, 'ALREADY_EXISTS', `Profile "${val.normalized.metadata.name}" 已存在`);
    }
    val.normalized.metadata.labels = {
      ...(val.normalized.metadata.labels ?? {}),
      'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
    };
    state.profiles.push(val.normalized);
    emitEvent('profile.changed');
    return clone(val.normalized) as T;
  }

  const profMatch = /^\/api\/v1\/profiles\/([^/]+)$/.exec(pathname);
  if (profMatch) {
    const name = decodeURIComponent(profMatch[1]);
    const idx = state.profiles.findIndex((p) => p.metadata.name === name);
    if (idx < 0) throw new MockAPIError(404, 'PROFILE_NOT_FOUND', `Profile "${name}" not found`);

    if (method === 'GET') {
      return clone(state.profiles[idx]) as T;
    }

    const existing = state.profiles[idx];
    if (!isConsoleManaged(existing.metadata.labels) && !adopt) {
      throw new MockAPIError(
        409,
        'EXTERNAL_RESOURCE_PROTECTED',
        `MockAcceleratorProfile "${name}" is externally managed; pass ?adopt=true to take over`,
      );
    }

    if (method === 'PUT') {
      const dryRun = parseDryRunParam(params);
      const val = normalizeAndValidateProfile({
        ...(body as unknown as MockAcceleratorProfile),
        metadata: {
          ...((body as unknown as MockAcceleratorProfile).metadata ?? {}),
          name,
        },
      });
      if (val.errors.length > 0) {
        throw new MockAPIError(422, 'INVALID_PROFILE', val.errors.join('；'));
      }

      const referencingPools = state.nodePools.filter(
        (p) => !p.spec.paused && p.spec.profileRef === name,
      );
      const affectedNodes: string[] = [];
      for (const n of state.nodes) {
        if (referencingPools.some((p) => matchesSelector(n.labels, p.spec.nodeSelector))) {
          affectedNodes.push(n.name);
        }
      }

      const preflight = runPreflight({
        proposedProfile: val.normalized,
        additionalAffectedNodes: affectedNodes,
        checkCapabilitiesOnAll: true,
        requireOnlineStatus: affectedNodes.length > 0,
      });
      if (dryRun) {
        return clone(preflight) as T;
      }
      if (!preflight.ok) {
        throw new MockAPIError(
          preflight.statusCode,
          'PREFLIGHT_FAILED',
          'profile update failed preflight checks',
          preflight,
        );
      }

      val.normalized.metadata.labels = {
        ...(existing.metadata.labels ?? {}),
        ...(val.normalized.metadata.labels ?? {}),
        'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
      };
      state.profiles[idx] = val.normalized;

      for (const pool of referencingPools) {
        for (const node of state.nodes) {
          if (matchesSelector(node.labels, pool.spec.nodeSelector)) {
            applyProfileToNode(node, pool, val.normalized);
          }
        }
      }
      recomputePoolMatches();
      recomputeFaultsOnDevices();
      emitEvent('profile.changed');
      return clone(val.normalized) as T;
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
    const pool = body as unknown as MockNodePool;
    const prof = state.profiles.find((p) => p.metadata.name === pool.spec?.profileRef);
    if (!prof) {
      return {
        ok: false,
        statusCode: 422,
        checks: [
          {
            name: 'schema',
            passed: false,
            code: 'PROFILE_NOT_FOUND',
            message: `引用的 Profile "${pool.spec?.profileRef}" 不存在`,
          },
        ],
        worstCaseProtoBytes: 0,
        budgetLimitBytes: BUDGET_LIMIT_BYTES,
        requiresDrain: false,
      } as T;
    }
    const preflight = runPreflight({
      proposedProfile: prof,
      proposedPool: pool,
      requireOnlineStatus: true,
    });
    return clone(preflight) as T;
  }
  if (pathname === '/api/v1/node-pools' && method === 'POST') {
    const dryRun = parseDryRunParam(params);
    const pool = clone(body as unknown as MockNodePool);
    const prof = state.profiles.find((p) => p.metadata.name === pool.spec?.profileRef);
    if (!prof) {
      throw new MockAPIError(404, 'PROFILE_NOT_FOUND', `profile "${pool.spec?.profileRef}" not found`);
    }
    const preflight = runPreflight({
      proposedProfile: prof,
      proposedPool: pool,
      requireOnlineStatus: !pool.spec.paused,
    });
    if (dryRun) {
      return clone(preflight) as T;
    }
    if (state.nodePools.some((p) => p.metadata.name === pool.metadata.name)) {
      throw new MockAPIError(409, 'ALREADY_EXISTS', `节点池 "${pool.metadata.name}" 已存在`);
    }
    if (!preflight.ok) {
      throw new MockAPIError(preflight.statusCode, 'PREFLIGHT_FAILED', '节点池预检未通过', preflight);
    }
    pool.metadata.labels = {
      ...(pool.metadata.labels ?? {}),
      'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
    };
    state.nodePools.push(pool);
    if (!pool.spec.paused) {
      for (const node of state.nodes) {
        if (matchesSelector(node.labels, pool.spec.nodeSelector)) {
          applyProfileToNode(node, pool, prof);
        }
      }
    }
    recomputePoolMatches();
    recomputeFaultsOnDevices();
    emitEvent('pool.changed');
    return clone(pool) as T;
  }

  const poolMatch = /^\/api\/v1\/node-pools\/([^/]+)$/.exec(pathname);
  if (poolMatch) {
    const name = decodeURIComponent(poolMatch[1]);
    const idx = state.nodePools.findIndex((p) => p.metadata.name === name);
    if (idx < 0) throw new MockAPIError(404, 'POOL_NOT_FOUND', `节点池 "${name}" not found`);

    if (method === 'GET') {
      recomputePoolMatches();
      return clone(state.nodePools[idx]) as T;
    }

    const existing = state.nodePools[idx];
    if (!isConsoleManaged(existing.metadata.labels) && !adopt) {
      throw new MockAPIError(
        409,
        'EXTERNAL_RESOURCE_PROTECTED',
        `MockNodePool "${name}" is externally managed; pass ?adopt=true to take over`,
      );
    }

    if (method === 'PUT') {
      const dryRun = parseDryRunParam(params);
      const updated = clone(body as unknown as MockNodePool);
      updated.metadata = { ...updated.metadata, name };

      const prof = state.profiles.find((p) => p.metadata.name === updated.spec?.profileRef);
      if (!prof) {
        throw new MockAPIError(
          404,
          'PROFILE_NOT_FOUND',
          `profile "${updated.spec?.profileRef}" not found`,
        );
      }

      const oldMatched = state.nodes
        .filter((n) => matchesSelector(n.labels, existing.spec.nodeSelector))
        .map((n) => n.name);
      const newMatched = updated.spec.paused
        ? []
        : state.nodes
            .filter((n) => matchesSelector(n.labels, updated.spec.nodeSelector))
            .map((n) => n.name);

      // Pause preserves currently applied config without touching running pods; active mutations preflight old ∪ new!
      const isPurePause =
        Boolean(updated.spec.paused) &&
        !existing.spec.paused &&
        updated.spec.profileRef === existing.spec.profileRef &&
        JSON.stringify(updated.spec.nodeSelector) === JSON.stringify(existing.spec.nodeSelector);

      const preflight = isPurePause
        ? {
            ok: true,
            statusCode: 200,
            checks: [
              {
                name: 'schema',
                passed: true,
                message: '暂停调和将保留存量节点配置，不中断活动 GPU Pod',
              },
            ],
            worstCaseProtoBytes: 0,
            budgetLimitBytes: BUDGET_LIMIT_BYTES,
            matchedNodes: oldMatched,
            requiresDrain: false,
          }
        : runPreflight({
            proposedProfile: prof,
            proposedPool: updated,
            additionalAffectedNodes: oldMatched,
            requireOnlineStatus: !updated.spec.paused,
          });

      if (dryRun) {
        return clone(preflight) as T;
      }
      if (!preflight.ok) {
        throw new MockAPIError(preflight.statusCode, 'PREFLIGHT_FAILED', '更新节点池预检未通过', preflight);
      }

      updated.metadata.labels = {
        ...(existing.metadata.labels ?? {}),
        ...(updated.metadata.labels ?? {}),
        'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
      };
      state.nodePools[idx] = updated;

      if (!updated.spec.paused) {
        for (const node of state.nodes) {
          if (newMatched.includes(node.name)) {
            applyProfileToNode(node, updated, prof);
          } else if (oldMatched.includes(node.name) && node.poolName === name) {
            clearNodeToIdle(node);
          }
        }
      }
      recomputePoolMatches();
      recomputeFaultsOnDevices();
      emitEvent('pool.changed');
      return clone(updated) as T;
    }

    if (method === 'DELETE') {
      const dryRun = parseDryRunParam(params);
      const affected = state.nodes
        .filter((n) => n.poolName === name || matchesSelector(n.labels, existing.spec.nodeSelector))
        .map((n) => n.name);
      const preflight = runPreflight({
        removingPoolName: name,
        additionalAffectedNodes: affected,
      });
      if (dryRun) {
        return clone(preflight) as T;
      }
      if (!preflight.ok) {
        throw new MockAPIError(
          preflight.statusCode,
          'PREFLIGHT_FAILED',
          '存在活动 GPU Pod，无法删除该节点池',
          preflight,
        );
      }

      state.nodePools.splice(idx, 1);
      for (const node of state.nodes) {
        if (node.poolName === name) {
          clearNodeToIdle(node);
        }
      }
      recomputePoolMatches();
      recomputeFaultsOnDevices();
      emitEvent('pool.changed');
      return { name, deleted: true } as T;
    }
  }

  // FaultPolicies
  if (pathname === '/api/v1/fault-policies' && method === 'GET') {
    return clone(state.faultPolicies) as T;
  }
  if (pathname === '/api/v1/fault-policies' && method === 'POST') {
    const pol = clone(body as unknown as MockFaultPolicy);
    validateFaultPolicy(pol);
    if (state.faultPolicies.some((f) => f.metadata.name === pol.metadata.name)) {
      throw new MockAPIError(409, 'ALREADY_EXISTS', `故障策略 "${pol.metadata.name}" 已存在`);
    }
    pol.metadata.labels = {
      ...(pol.metadata.labels ?? {}),
      'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
    };
    const durMs = parseGoDurationMs(pol.spec.duration);
    if (durMs && pol.spec.enabled) {
      state.faultExpiryMs[pol.metadata.name] = Date.now() + durMs;
    }
    state.faultPolicies.push(pol);
    recomputeFaultsOnDevices();
    emitEvent('fault.changed');
    return clone(pol) as T;
  }

  const faultMatch = /^\/api\/v1\/fault-policies\/([^/]+)$/.exec(pathname);
  if (faultMatch) {
    const name = decodeURIComponent(faultMatch[1]);
    const idx = state.faultPolicies.findIndex((f) => f.metadata.name === name);
    if (idx < 0) throw new MockAPIError(404, 'FAULT_NOT_FOUND', `故障策略 "${name}" not found`);

    if (method === 'GET') {
      return clone(state.faultPolicies[idx]) as T;
    }

    const existing = state.faultPolicies[idx];
    if (!isConsoleManaged(existing.metadata.labels) && !adopt) {
      throw new MockAPIError(
        409,
        'EXTERNAL_RESOURCE_PROTECTED',
        `MockFaultPolicy "${name}" is externally managed; pass ?adopt=true to take over`,
      );
    }

    if (method === 'PUT') {
      const updated = clone(body as unknown as MockFaultPolicy);
      updated.metadata = {
        ...(existing.metadata ?? {}),
        ...(updated.metadata ?? {}),
        name,
        labels: {
          ...(existing.metadata.labels ?? {}),
          ...(updated.metadata.labels ?? {}),
          'kmockgpu.io/managed-by': CONSOLE_MANAGED_BY,
        },
      };
      validateFaultPolicy(updated);
      const durMs = parseGoDurationMs(updated.spec.duration);
      if (durMs && updated.spec.enabled) {
        state.faultExpiryMs[name] = Date.now() + durMs;
      } else {
        delete state.faultExpiryMs[name];
      }
      updated.status = undefined;
      state.faultPolicies[idx] = updated;
      recomputeFaultsOnDevices();
      emitEvent('fault.changed');
      return clone(updated) as T;
    }

    if (method === 'DELETE') {
      state.faultPolicies.splice(idx, 1);
      delete state.faultExpiryMs[name];
      recomputeFaultsOnDevices();
      emitEvent('fault.changed');
      return { name, deleted: true } as T;
    }
  }

  throw new MockAPIError(404, 'MOCK_ROUTE_NOT_FOUND', `未匹配的 Mock 接口：${method} ${pathname}`);
}
