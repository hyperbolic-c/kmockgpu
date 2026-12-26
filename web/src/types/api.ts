export type VendorID = 'nvidia' | 'ascend' | 'metax' | 'kunlunxin';
export type AgentPhase = 'Idle' | 'Active' | 'Reloading' | 'Blocked' | 'Error' | 'Offline';
export type AllocationMode = 'whole-card' | 'hami' | 'dra';
export type FidelityLevel = 'l1' | 'l2';

export interface UIConfig {
  authMode: 'token' | 'none';
  clusterName: string;
  namespace: string;
  version: string;
  allowPodDrain: boolean;
}

export interface AuthMe {
  authenticated: boolean;
  principal: string;
  authMode: 'token' | 'none';
}

export interface VendorSummary {
  total: number;
  healthy: number;
  allocated: number;
}

export interface OverviewSummary {
  totalNodes: number;
  activeMockNodes: number;
  idleNodes: number;
  blockedNodes: number;
  errorNodes: number;
  offlineNodes: number;
  totalDevices: number;
  healthyDevices: number;
  allocatedDevices: number;
  activeAllocations: number;
  activeFaults: number;
  profileCount: number;
  nodePoolCount: number;
  faultPolicyCount: number;
  byVendor: Record<string, VendorSummary>;
}

export interface BlockingPodInfo {
  podUID: string;
  namespace: string;
  podName: string;
  containerName: string;
  devices?: string[];
}

export interface NodeCapabilitiesSnapshot {
  runtimeKind: string;
  containerdVersion: string;
  nriAvailable: boolean;
  kubeletSockAvailable: boolean;
  procfsHookSupported: boolean;
  hamiSupported: boolean;
  draEnabled: boolean;
  l1Supported: boolean;
  l2Supported: boolean;
  recommendedL2Mode: string;
  l2RejectReason?: string;
  observedExternalPlugins?: string[];
}

export interface GroupStatusSnapshot {
  name: string;
  vendor: VendorID;
  model: string;
  fidelity: FidelityLevel;
  allocationEngine: string;
  hamiEnabled: boolean;
  draEnabled: boolean;
  count: number;
  healthyCount: number;
  resourceNames?: string[];
}

export interface DeviceStatusSnapshot {
  uid: string;
  groupName: string;
  vendor: VendorID;
  model: string;
  slotKey: string;
  logicalIndex: number;
  effectiveBDF: string;
  numaNode: number;
  healthy: boolean;
  busPresent: boolean;
  driverInitFailed?: boolean;
  physicalMemoryBytes: number;
  allocatedMemoryBytes: number;
  availableMemoryBytes: number;
  computeBasisPoints: number;
  allocatedComputeBP: number;
  temperatureMilliC: number;
  powerUsageMilliWatts: number;
  activeFaults?: string[];
  hasOverride: boolean;
}

export interface AllocationEntrySnapshot {
  vendor: VendorID;
  resourceName: string;
  deviceUID: string;
  memoryBytes: number;
  computeBasisPoints: number;
}

export interface AllocationStatusSnapshot {
  setUID: string;
  podUID: string;
  namespace: string;
  podName: string;
  containerName: string;
  source?: 'device-plugin' | 'hami' | 'dra' | 'pod-resources';
  phase: string;
  entries: AllocationEntrySnapshot[];
}

export interface SurfaceStatus {
  name: string;
  stage?: number | string;
  desiredRevision: number;
  observedRevision: number;
  lastError?: string;
}

export interface NodeStatusDoc {
  schemaVersion: string;
  nodeName: string;
  phase: AgentPhase;
  agentVersion?: string;
  agentEpoch?: number;
  revision?: number;
  appliedProfileName?: string;
  appliedProfileHash?: string;
  desiredProfileHash?: string;
  blockedReason?: string;
  blockingPods?: BlockingPodInfo[];
  lastError?: string;
  updatedAt: string;
  heartbeatAt: string;
  capabilities: NodeCapabilitiesSnapshot;
  groups?: GroupStatusSnapshot[];
  devices?: DeviceStatusSnapshot[];
  allocations?: AllocationStatusSnapshot[];
  surfaceBoard?: SurfaceStatus[];
}

export interface DeviceTelemetryOverride {
  operationID: string;
  deviceUID: string;
  temperatureMilliC?: number;
  powerUsageMilliWatts?: number;
  memoryUsedBytes?: number;
  computeUtilBP?: number;
  expiresAt?: string;
}

export interface NodeDetail {
  name: string;
  ready: boolean;
  labels: Record<string, string>;
  kubeletVersion?: string;
  osImage?: string;
  capacity?: Record<string, string>;
  allocatable?: Record<string, string>;
  agentOnline: boolean;
  phase: AgentPhase;
  poolName?: string;
  profileName?: string;
  bindingMode: 'per-node' | 'node-pool' | 'none';
  managedBy?: string;
  conflictedPools?: string[];
  status?: NodeStatusDoc;
  overrides?: Record<string, DeviceTelemetryOverride>;
}

export interface Preset {
  id: string;
  displayName: string;
  vendor: VendorID;
  model: string;
  driverVersion: string;
  memoryGiB: number;
  memoryBytes: number;
  powerLimitMilliWatts: number;
  l2Supported: boolean;
  l2Note?: string;
  supportedModes: AllocationMode[];
  defaultCount: number;
  maxRecommendedCount: number;
  wholeCardResource: string;
  draDriverName: string;
}

export interface GroupBuildRequest {
  presetID: string;
  groupName?: string;
  count: number;
  mode: AllocationMode;
  fidelity: FidelityLevel;
  memoryFactor?: number;
  nodePartitionMode?: string;
  maxInstances?: number;
}

export interface PreflightCheck {
  name: string;
  passed: boolean;
  code?: string;
  message: string;
}

export interface NodeConflict {
  nodeName: string;
  pools: string[];
}

export interface PreflightResult {
  ok: boolean;
  statusCode: number;
  checks: PreflightCheck[];
  worstCaseProtoBytes: number;
  budgetLimitBytes: number;
  matchedNodes?: string[];
  conflictedNodes?: NodeConflict[];
  blockingPods?: BlockingPodInfo[];
  requiresDrain: boolean;
}

export interface ObjectMeta {
  name: string;
  namespace?: string;
  uid?: string;
  resourceVersion?: string;
  labels?: Record<string, string>;
  annotations?: Record<string, string>;
}

export interface NodeGPUConfigApplyResult {
  nodeName: string;
  poolName: string;
  profileName: string;
  preflight: PreflightResult;
}

export interface NodeGPUConfigDeleteResult {
  nodeName: string;
  deletedPool: string;
}

export interface MockAcceleratorProfile {
  apiVersion: string;
  kind: string;
  metadata: ObjectMeta;
  spec: {
    randomSeed?: number;
    kernelLog?: { mode?: string; hostWriteAuthorized?: boolean };
    acceleratorGroups: Array<{
      name: string;
      vendor: VendorID;
      fidelity: FidelityLevel;
      model: string;
      count: number;
      driverVersion?: string;
      resources?: {
        physical?: { memoryBytes?: number; powerLimitMilliWatts?: number };
      };
      hami?: { enabled: boolean };
      dra?: { driverName?: string };
    }>;
  };
}

export interface MockNodePool {
  apiVersion: string;
  kind: string;
  metadata: ObjectMeta;
  spec: {
    nodeSelector: Record<string, string>;
    profileRef: string;
    paused?: boolean;
    randomSeed?: number;
  };
  status?: {
    matchedNodes?: string[];
    syncedNodes?: string[];
    conflictedNodes?: string[];
    conditions?: Array<{ type: string; status: string; reason?: string; message?: string }>;
  };
}

export type FaultType =
  | 'device_lost'
  | 'device_bus_absent'
  | 'driver_init_fail'
  | 'ecc_double_bit'
  | 'page_retirement'
  | 'contained_error';

export interface MockFaultPolicy {
  apiVersion: string;
  kind: string;
  metadata: ObjectMeta;
  spec: {
    enabled: boolean;
    nodeSelector?: Record<string, string>;
    nodeNames?: string[];
    deviceSelector: {
      vendor?: VendorID;
      groupName?: string;
      slotKeys?: string[];
      deviceUID?: string;
    };
    faultType: FaultType;
    action?: 'inject' | 'clear';
    duration?: string;
  };
  status?: {
    phase?: string;
    activeNodes?: string[];
    appliedFaults?: Array<{
      nodeName: string;
      deviceUID: string;
      faultType: FaultType;
      sequence?: number;
      appliedAt?: string;
    }>;
  };
}

export interface ProfileValidationResult {
  valid: boolean;
  errors: string[];
  worstCaseProtoBytes: number;
  budgetLimitBytes: number;
}
