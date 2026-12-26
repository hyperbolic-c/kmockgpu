import type {
  DeviceStatusSnapshot,
  MockAcceleratorProfile,
  MockFaultPolicy,
  MockNodePool,
  NodeDetail,
  Preset,
  VendorID,
} from '../types/api';

export const MOCK_DEMO_TOKEN = 'mock-preview-token';

export const MOCK_PRESETS: Preset[] = [
  {
    id: 'nvidia-a100-40g',
    displayName: 'NVIDIA A100 SXM4 40GB',
    vendor: 'nvidia',
    model: 'NVIDIA-A100-SXM4-40GB',
    driverVersion: '550.90.07',
    memoryGiB: 40,
    memoryBytes: 40 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 400000,
    l2Supported: true,
    l2Note: 'Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 4,
    maxRecommendedCount: 8,
    wholeCardResource: 'nvidia.com/gpu',
    draDriverName: 'gpu.nvidia.kmockgpu.io',
  },
  {
    id: 'nvidia-a100-80g',
    displayName: 'NVIDIA A100 SXM4 80GB',
    vendor: 'nvidia',
    model: 'NVIDIA-A100-SXM4-80GB',
    driverVersion: '550.90.07',
    memoryGiB: 80,
    memoryBytes: 80 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 400000,
    l2Supported: true,
    l2Note: 'Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 4,
    maxRecommendedCount: 8,
    wholeCardResource: 'nvidia.com/gpu',
    draDriverName: 'gpu.nvidia.kmockgpu.io',
  },
  {
    id: 'nvidia-h100-80g',
    displayName: 'NVIDIA H100 80GB HBM3',
    vendor: 'nvidia',
    model: 'NVIDIA H100 80GB HBM3',
    driverVersion: '550.163.01',
    memoryGiB: 80,
    memoryBytes: 80 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 700000,
    l2Supported: true,
    l2Note: 'Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 8,
    maxRecommendedCount: 8,
    wholeCardResource: 'nvidia.com/gpu',
    draDriverName: 'gpu.nvidia.kmockgpu.io',
  },
  {
    id: 'nvidia-l40s-48g',
    displayName: 'NVIDIA L40S 48GB',
    vendor: 'nvidia',
    model: 'NVIDIA-L40S',
    driverVersion: '550.90.07',
    memoryGiB: 48,
    memoryBytes: 48 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 350000,
    l2Supported: true,
    l2Note: 'Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 4,
    maxRecommendedCount: 8,
    wholeCardResource: 'nvidia.com/gpu',
    draDriverName: 'gpu.nvidia.kmockgpu.io',
  },
  {
    id: 'ascend-910b4-32g',
    displayName: 'Huawei Ascend 910B4 32GB',
    vendor: 'ascend',
    model: 'Ascend910B4',
    driverVersion: '24.1.rc2',
    memoryGiB: 32,
    memoryBytes: 32 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 350000,
    l2Supported: true,
    l2Note: 'Supported via thin C libdcmi.so shim when NRI is enabled',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 4,
    maxRecommendedCount: 8,
    wholeCardResource: 'huawei.com/Ascend910B4',
    draDriverName: 'npu.ascend.kmockgpu.io',
  },
  {
    id: 'metax-c500-64g',
    displayName: 'MetaX C500 64GB',
    vendor: 'metax',
    model: 'MetaX-C500',
    driverVersion: '2.27.0',
    memoryGiB: 64,
    memoryBytes: 64 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 350000,
    l2Supported: false,
    l2Note: 'L2 schema-gated pending Grade-B official mxsml.h SDK header',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 4,
    maxRecommendedCount: 8,
    wholeCardResource: 'metax-tech.com/gpu',
    draDriverName: 'gpu.metax.kmockgpu.io',
  },
  {
    id: 'kunlun-r200-32g',
    displayName: 'KunlunXin R200/R300 32GB',
    vendor: 'kunlunxin',
    model: 'KunlunXin-R300',
    driverVersion: '4.0.21',
    memoryGiB: 32,
    memoryBytes: 32 * 1024 * 1024 * 1024,
    powerLimitMilliWatts: 300000,
    l2Supported: false,
    l2Note: 'L2 schema-gated pending Grade-B official xpuml.h SDK header',
    supportedModes: ['whole-card', 'hami', 'dra'],
    defaultCount: 4,
    maxRecommendedCount: 8,
    wholeCardResource: 'kunlunxin.com/xpu',
    draDriverName: 'xpu.kunlunxin.kmockgpu.io',
  },
];

const GiB = 1024 * 1024 * 1024;

export interface DeviceBaseline {
  temperatureMilliC: number;
  powerUsageMilliWatts: number;
}

export function makeMockDevices(params: {
  nodeName: string;
  groupName: string;
  vendor: VendorID;
  model: string;
  count: number;
  memoryBytes: number;
  baseTempMilliC?: number;
  basePowerMilliW?: number;
  startIndex?: number;
}): DeviceStatusSnapshot[] {
  const {
    nodeName,
    groupName,
    vendor,
    model,
    count,
    memoryBytes,
    baseTempMilliC = 42000,
    basePowerMilliW = 115000,
    startIndex = 0,
  } = params;

  const out: DeviceStatusSnapshot[] = [];
  for (let i = 0; i < count; i++) {
    const idx = startIndex + i;
    const bus = (0x1a + idx * 4).toString(16).padStart(2, '0');
    out.push({
      uid: `km-${vendor}-${nodeName}-card-${idx}`,
      groupName,
      vendor,
      model,
      slotKey: `card-${idx}`,
      logicalIndex: idx,
      effectiveBDF: `0000:${bus}:00.0`,
      numaNode: count > 1 && i >= Math.floor(count / 2) ? 1 : 0,
      healthy: true,
      busPresent: true,
      physicalMemoryBytes: memoryBytes,
      allocatedMemoryBytes: 0,
      availableMemoryBytes: memoryBytes,
      computeBasisPoints: 10000,
      allocatedComputeBP: 0,
      temperatureMilliC: baseTempMilliC + i * 2500,
      powerUsageMilliWatts: basePowerMilliW + i * 18000,
      activeFaults: [],
      hasOverride: false,
    });
  }
  return out;
}

export interface MockClusterState {
  authMode: 'token' | 'none';
  authenticated: boolean;
  nodes: NodeDetail[];
  profiles: MockAcceleratorProfile[];
  nodePools: MockNodePool[];
  faultPolicies: MockFaultPolicy[];
  deviceBaselines: Record<string, DeviceBaseline>;
  faultExpiryMs: Record<string, number>;
}

export function createInitialMockState(): MockClusterState {
  const nowMs = Date.now();
  const now = new Date(nowMs).toISOString();
  const deviceBaselines: Record<string, DeviceBaseline> = {};

  const recordBaselines = (devs: DeviceStatusSnapshot[]) => {
    for (const d of devs) {
      deviceBaselines[d.uid] = {
        temperatureMilliC: d.temperatureMilliC,
        powerUsageMilliWatts: d.powerUsageMilliWatts,
      };
    }
  };

  // Node 1: Active NVIDIA 4x A100 80GB (per-node), 1 multi-GPU pod allocated, 1 telemetry override
  const n1Devices = makeMockDevices({
    nodeName: 'gpu-node-01',
    groupName: 'nvidia-a100-80g-whole-card-pool',
    vendor: 'nvidia',
    model: 'NVIDIA-A100-SXM4-80GB',
    count: 4,
    memoryBytes: 80 * GiB,
    baseTempMilliC: 54000,
    basePowerMilliW: 245000,
  });
  recordBaselines(n1Devices);
  n1Devices[0].allocatedMemoryBytes = 80 * GiB;
  n1Devices[0].availableMemoryBytes = 0;
  n1Devices[0].allocatedComputeBP = 10000;
  n1Devices[0].temperatureMilliC = 76000;
  n1Devices[0].powerUsageMilliWatts = 365000;
  n1Devices[0].hasOverride = true;

  n1Devices[1].allocatedMemoryBytes = 80 * GiB;
  n1Devices[1].availableMemoryBytes = 0;
  n1Devices[1].allocatedComputeBP = 10000;

  // Node 2: Active Ascend 4x 910B4 32GB (HAMi node-pool), card-2 has active device_lost fault
  const n2Devices = makeMockDevices({
    nodeName: 'gpu-node-02',
    groupName: 'ascend-910b4-hami-pool',
    vendor: 'ascend',
    model: 'Ascend910B4',
    count: 4,
    memoryBytes: 32 * GiB,
    baseTempMilliC: 48000,
    basePowerMilliW: 190000,
  });
  recordBaselines(n2Devices);
  n2Devices[0].allocatedMemoryBytes = 12 * GiB;
  n2Devices[0].availableMemoryBytes = 20 * GiB;
  n2Devices[0].allocatedComputeBP = 5000;
  n2Devices[2].healthy = false;
  n2Devices[2].activeFaults = ['device_lost'];

  // Node 3: Blocked heterogeneous node (2x H100 DRA + 2x MetaX C500 L1-A), active DP Pod blocking reload
  const n3H100 = makeMockDevices({
    nodeName: 'gpu-node-03',
    groupName: 'nvidia-h100-dra-pool',
    vendor: 'nvidia',
    model: 'NVIDIA H100 80GB HBM3',
    count: 2,
    memoryBytes: 80 * GiB,
    baseTempMilliC: 61000,
    basePowerMilliW: 410000,
    startIndex: 0,
  });
  const n3MetaX = makeMockDevices({
    nodeName: 'gpu-node-03',
    groupName: 'metax-c500-whole-card-pool',
    vendor: 'metax',
    model: 'MetaX-C500',
    count: 2,
    memoryBytes: 64 * GiB,
    baseTempMilliC: 46000,
    basePowerMilliW: 175000,
    startIndex: 2,
  });
  const n3Devices = [...n3H100, ...n3MetaX];
  recordBaselines(n3Devices);
  n3MetaX[0].allocatedMemoryBytes = 64 * GiB;
  n3MetaX[0].availableMemoryBytes = 0;
  n3MetaX[0].allocatedComputeBP = 10000;

  // Node 5: Active KunlunXin 4x R300 (no NRI, externally managed by argocd)
  const n5Devices = makeMockDevices({
    nodeName: 'gpu-node-05',
    groupName: 'kunlun-r300-pool',
    vendor: 'kunlunxin',
    model: 'KunlunXin-R300',
    count: 4,
    memoryBytes: 32 * GiB,
    baseTempMilliC: 44000,
    basePowerMilliW: 155000,
  });
  recordBaselines(n5Devices);

  const nodes: NodeDetail[] = [
    {
      name: 'gpu-node-01',
      ready: true,
      labels: {
        'kubernetes.io/hostname': 'gpu-node-01',
        role: 'ai-training',
        zone: 'az-east-1',
        'kmockgpu.io/managed': 'true',
      },
      kubeletVersion: 'v1.37.0',
      osImage: 'Debian GNU/Linux 13 (trixie)',
      capacity: { cpu: '64', memory: '256Gi', 'nvidia.com/gpu': '4' },
      allocatable: { cpu: '62', memory: '248Gi', 'nvidia.com/gpu': '4' },
      agentOnline: true,
      phase: 'Active',
      poolName: 'node-gpu-node-01',
      profileName: 'node-gpu-node-01',
      bindingMode: 'per-node',
      managedBy: 'kmockgpu-console',
      overrides: {
        [n1Devices[0].uid]: {
          operationID: 'mock-ov-1',
          deviceUID: n1Devices[0].uid,
          temperatureMilliC: 76000,
          powerUsageMilliWatts: 365000,
        },
      },
      status: {
        schemaVersion: 'v1alpha1',
        nodeName: 'gpu-node-01',
        phase: 'Active',
        agentVersion: 'v0.2.0',
        agentEpoch: 3,
        revision: 12,
        appliedProfileName: 'node-gpu-node-01',
        appliedProfileHash: 'sha256:a91f4c082d7e31b6e440',
        desiredProfileHash: 'sha256:a91f4c082d7e31b6e440',
        updatedAt: now,
        heartbeatAt: now,
        capabilities: {
          runtimeKind: 'containerd',
          containerdVersion: '2.4.3',
          nriAvailable: true,
          kubeletSockAvailable: true,
          procfsHookSupported: true,
          hamiSupported: true,
          draEnabled: true,
          l1Supported: true,
          l2Supported: true,
          recommendedL2Mode: 'nri-mokka-strict',
        },
        groups: [
          {
            name: 'nvidia-a100-80g-whole-card-pool',
            vendor: 'nvidia',
            model: 'NVIDIA-A100-SXM4-80GB',
            fidelity: 'l1',
            allocationEngine: 'device-plugin',
            hamiEnabled: false,
            draEnabled: false,
            count: 4,
            healthyCount: 4,
            resourceNames: ['nvidia.com/gpu'],
          },
        ],
        devices: n1Devices,
        allocations: [
          {
            setUID: 'alloc-llama3-train-0',
            podUID: 'pod-uid-llama3-train-0',
            namespace: 'ml-training',
            podName: 'llama3-70b-worker-0',
            containerName: 'trainer',
            source: 'device-plugin',
            phase: 'Active',
            entries: [
              {
                vendor: 'nvidia',
                resourceName: 'nvidia.com/gpu',
                deviceUID: n1Devices[0].uid,
                memoryBytes: 80 * GiB,
                computeBasisPoints: 10000,
              },
              {
                vendor: 'nvidia',
                resourceName: 'nvidia.com/gpu',
                deviceUID: n1Devices[1].uid,
                memoryBytes: 80 * GiB,
                computeBasisPoints: 10000,
              },
            ],
          },
        ],
      },
    },
    {
      name: 'gpu-node-02',
      ready: true,
      labels: {
        'kubernetes.io/hostname': 'gpu-node-02',
        role: 'ascend-pool',
        zone: 'az-east-1',
        'kmockgpu.io/managed': 'true',
      },
      kubeletVersion: 'v1.37.0',
      osImage: 'Ubuntu 24.04.2 LTS',
      capacity: { cpu: '96', memory: '512Gi', 'huawei.com/Ascend910B4': '16' },
      allocatable: { cpu: '94', memory: '500Gi', 'huawei.com/Ascend910B4': '16' },
      agentOnline: true,
      phase: 'Active',
      poolName: 'pool-ascend-hami',
      profileName: 'profile-ascend-910b4-hami',
      bindingMode: 'node-pool',
      managedBy: 'kmockgpu-console',
      status: {
        schemaVersion: 'v1alpha1',
        nodeName: 'gpu-node-02',
        phase: 'Active',
        agentVersion: 'v0.2.0',
        agentEpoch: 2,
        revision: 9,
        appliedProfileName: 'profile-ascend-910b4-hami',
        appliedProfileHash: 'sha256:7bc312f990ea104d23c1',
        desiredProfileHash: 'sha256:7bc312f990ea104d23c1',
        updatedAt: now,
        heartbeatAt: now,
        capabilities: {
          runtimeKind: 'containerd',
          containerdVersion: '2.4.3',
          nriAvailable: true,
          kubeletSockAvailable: true,
          procfsHookSupported: true,
          hamiSupported: true,
          draEnabled: true,
          l1Supported: true,
          l2Supported: true,
          recommendedL2Mode: 'nri-libdcmi-shim',
        },
        groups: [
          {
            name: 'ascend-910b4-hami-pool',
            vendor: 'ascend',
            model: 'Ascend910B4',
            fidelity: 'l1',
            allocationEngine: 'device-plugin',
            hamiEnabled: true,
            draEnabled: false,
            count: 4,
            healthyCount: 3,
            resourceNames: [
              'huawei.com/Ascend910B4',
              'huawei.com/Ascend910B4-memory',
              'huawei.com/Ascend910B4-core',
            ],
          },
        ],
        devices: n2Devices,
        allocations: [
          {
            setUID: 'alloc-qwen-vnpu-1',
            podUID: 'pod-uid-qwen-vnpu-1',
            namespace: 'inference',
            podName: 'qwen2-5-serving-5f8d',
            containerName: 'vllm-ascend',
            source: 'hami',
            phase: 'Active',
            entries: [
              {
                vendor: 'ascend',
                resourceName: 'huawei.com/Ascend910B4',
                deviceUID: n2Devices[0].uid,
                memoryBytes: 12 * GiB,
                computeBasisPoints: 5000,
              },
            ],
          },
        ],
      },
    },
    {
      name: 'gpu-node-03',
      ready: true,
      labels: {
        'kubernetes.io/hostname': 'gpu-node-03',
        role: 'heterogeneous',
        zone: 'az-east-2',
        'kmockgpu.io/managed': 'true',
      },
      kubeletVersion: 'v1.37.0',
      osImage: 'Debian GNU/Linux 13 (trixie)',
      capacity: { cpu: '64', memory: '384Gi', 'metax-tech.com/gpu': '2' },
      allocatable: { cpu: '62', memory: '376Gi', 'metax-tech.com/gpu': '2' },
      agentOnline: true,
      phase: 'Blocked',
      poolName: 'node-gpu-node-03',
      profileName: 'profile-mixed-h100-metax',
      bindingMode: 'per-node',
      managedBy: 'kmockgpu-console',
      status: {
        schemaVersion: 'v1alpha1',
        nodeName: 'gpu-node-03',
        phase: 'Blocked',
        agentVersion: 'v0.2.0',
        agentEpoch: 5,
        revision: 17,
        appliedProfileName: 'profile-mixed-h100-metax',
        appliedProfileHash: 'sha256:d4421a8e01fb562c1109',
        desiredProfileHash: 'sha256:9f002b7e12ca44180077',
        blockedReason: '检测到 1 个活跃 GPU Pod (ml-eval/deepseek-bench-0) 占用加速卡，热重载已安全暂挂',
        blockingPods: [
          {
            podUID: 'pod-uid-deepseek-bench-0',
            namespace: 'ml-eval',
            podName: 'deepseek-bench-0',
            containerName: 'evaluator',
            devices: [n3MetaX[0].uid],
          },
        ],
        updatedAt: now,
        heartbeatAt: now,
        capabilities: {
          runtimeKind: 'containerd',
          containerdVersion: '2.4.3',
          nriAvailable: true,
          kubeletSockAvailable: true,
          procfsHookSupported: true,
          hamiSupported: true,
          draEnabled: true,
          l1Supported: true,
          l2Supported: true,
          recommendedL2Mode: 'nri-mokka-strict',
        },
        groups: [
          {
            name: 'nvidia-h100-dra-pool',
            vendor: 'nvidia',
            model: 'NVIDIA H100 80GB HBM3',
            fidelity: 'l2',
            allocationEngine: 'dra',
            hamiEnabled: false,
            draEnabled: true,
            count: 2,
            healthyCount: 2,
            resourceNames: ['gpu.nvidia.kmockgpu.io'],
          },
          {
            name: 'metax-c500-whole-card-pool',
            vendor: 'metax',
            model: 'MetaX-C500',
            fidelity: 'l1',
            allocationEngine: 'device-plugin',
            hamiEnabled: false,
            draEnabled: false,
            count: 2,
            healthyCount: 2,
            resourceNames: ['metax-tech.com/gpu'],
          },
        ],
        devices: n3Devices,
        allocations: [
          {
            setUID: 'alloc-deepseek-bench-0',
            podUID: 'pod-uid-deepseek-bench-0',
            namespace: 'ml-eval',
            podName: 'deepseek-bench-0',
            containerName: 'evaluator',
            source: 'device-plugin',
            phase: 'Active',
            entries: [
              {
                vendor: 'metax',
                resourceName: 'metax-tech.com/gpu',
                deviceUID: n3MetaX[0].uid,
                memoryBytes: 64 * GiB,
                computeBasisPoints: 10000,
              },
            ],
          },
        ],
      },
    },
    {
      name: 'gpu-node-04',
      ready: true,
      labels: {
        'kubernetes.io/hostname': 'gpu-node-04',
        role: 'ai-sim',
        zone: 'az-east-2',
      },
      kubeletVersion: 'v1.37.0',
      osImage: 'Debian GNU/Linux 13 (trixie)',
      capacity: { cpu: '32', memory: '128Gi' },
      allocatable: { cpu: '30', memory: '120Gi' },
      agentOnline: true,
      phase: 'Idle',
      bindingMode: 'none',
      status: {
        schemaVersion: 'v1alpha1',
        nodeName: 'gpu-node-04',
        phase: 'Idle',
        agentVersion: 'v0.2.0',
        agentEpoch: 1,
        revision: 0,
        updatedAt: now,
        heartbeatAt: now,
        capabilities: {
          runtimeKind: 'containerd',
          containerdVersion: '2.4.3',
          nriAvailable: true,
          kubeletSockAvailable: true,
          procfsHookSupported: true,
          hamiSupported: true,
          draEnabled: true,
          l1Supported: true,
          l2Supported: true,
          recommendedL2Mode: 'nri-mokka-strict',
        },
        groups: [],
        devices: [],
        allocations: [],
      },
    },
    {
      name: 'gpu-node-05',
      ready: true,
      labels: {
        'kubernetes.io/hostname': 'gpu-node-05',
        role: 'kunlun-edge',
        zone: 'az-west-1',
        'kmockgpu.io/managed': 'true',
      },
      kubeletVersion: 'v1.35.2+k3s1',
      osImage: 'Ubuntu 24.04.2 LTS',
      capacity: { cpu: '32', memory: '128Gi', 'kunlunxin.com/xpu': '4' },
      allocatable: { cpu: '30', memory: '122Gi', 'kunlunxin.com/xpu': '4' },
      agentOnline: true,
      phase: 'Active',
      poolName: 'pool-kunlun-edge',
      profileName: 'profile-kunlun-r300',
      bindingMode: 'node-pool',
      managedBy: 'argocd',
      status: {
        schemaVersion: 'v1alpha1',
        nodeName: 'gpu-node-05',
        phase: 'Active',
        agentVersion: 'v0.2.0',
        agentEpoch: 2,
        revision: 4,
        appliedProfileName: 'profile-kunlun-r300',
        appliedProfileHash: 'sha256:55aa891f0c20911b4480',
        desiredProfileHash: 'sha256:55aa891f0c20911b4480',
        updatedAt: now,
        heartbeatAt: now,
        capabilities: {
          runtimeKind: 'k3s-containerd',
          containerdVersion: '2.1.5',
          nriAvailable: false,
          kubeletSockAvailable: true,
          procfsHookSupported: true,
          hamiSupported: false,
          draEnabled: false,
          l1Supported: true,
          l2Supported: false,
          recommendedL2Mode: 'unsupported',
          l2RejectReason: 'NRI socket (/var/run/nri/nri.sock) unavailable on K3s node (E14)',
        },
        groups: [
          {
            name: 'kunlun-r300-pool',
            vendor: 'kunlunxin',
            model: 'KunlunXin-R300',
            fidelity: 'l1',
            allocationEngine: 'device-plugin',
            hamiEnabled: false,
            draEnabled: false,
            count: 4,
            healthyCount: 4,
            resourceNames: ['kunlunxin.com/xpu'],
          },
        ],
        devices: n5Devices,
        allocations: [],
      },
    },
    {
      name: 'gpu-node-06',
      ready: false,
      labels: {
        'kubernetes.io/hostname': 'gpu-node-06',
        role: 'ai-sim',
        zone: 'az-west-1',
      },
      kubeletVersion: 'v1.37.0',
      osImage: 'Debian GNU/Linux 13 (trixie)',
      capacity: { cpu: '32', memory: '128Gi' },
      allocatable: { cpu: '30', memory: '120Gi' },
      agentOnline: false,
      phase: 'Offline',
      bindingMode: 'none',
    },
  ];

  const profiles: MockAcceleratorProfile[] = [
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: {
        name: 'node-gpu-node-01',
        labels: {
          'kmockgpu.io/managed-by': 'kmockgpu-console',
          'kmockgpu.io/binding-mode': 'per-node',
          'kmockgpu.io/target-node': 'gpu-node-01',
        },
        annotations: {
          'kmockgpu.io/target-node': 'gpu-node-01',
        },
      },
      spec: {
        kernelLog: { mode: 'simulated', hostWriteAuthorized: false },
        acceleratorGroups: [
          {
            name: 'nvidia-a100-80g-whole-card-pool',
            vendor: 'nvidia',
            fidelity: 'l1',
            model: 'NVIDIA-A100-SXM4-80GB',
            driverVersion: '550.90.07',
            count: 4,
            resources: { physical: { memoryBytes: 80 * GiB, powerLimitMilliWatts: 400000 } },
          },
        ],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: {
        name: 'profile-nvidia-a100-4x80g',
        labels: { 'kmockgpu.io/managed-by': 'kmockgpu-console' },
      },
      spec: {
        kernelLog: { mode: 'simulated', hostWriteAuthorized: false },
        acceleratorGroups: [
          {
            name: 'nvidia-a100-80g-pool',
            vendor: 'nvidia',
            fidelity: 'l1',
            model: 'NVIDIA-A100-SXM4-80GB',
            driverVersion: '550.90.07',
            count: 4,
            resources: { physical: { memoryBytes: 80 * GiB, powerLimitMilliWatts: 400000 } },
          },
        ],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: {
        name: 'profile-ascend-910b4-hami',
        labels: { 'kmockgpu.io/managed-by': 'kmockgpu-console' },
      },
      spec: {
        kernelLog: { mode: 'simulated', hostWriteAuthorized: false },
        acceleratorGroups: [
          {
            name: 'ascend-910b4-hami-pool',
            vendor: 'ascend',
            fidelity: 'l1',
            model: 'Ascend910B4',
            driverVersion: '24.1.rc2',
            count: 4,
            hami: { enabled: true },
            resources: { physical: { memoryBytes: 32 * GiB, powerLimitMilliWatts: 350000 } },
          },
        ],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: {
        name: 'profile-mixed-h100-metax',
        labels: { 'kmockgpu.io/managed-by': 'kmockgpu-console' },
      },
      spec: {
        kernelLog: { mode: 'simulated', hostWriteAuthorized: false },
        acceleratorGroups: [
          {
            name: 'nvidia-h100-dra-pool',
            vendor: 'nvidia',
            fidelity: 'l2',
            model: 'NVIDIA H100 80GB HBM3',
            driverVersion: '550.163.01',
            count: 2,
            dra: { driverName: 'gpu.nvidia.kmockgpu.io' },
            resources: { physical: { memoryBytes: 80 * GiB, powerLimitMilliWatts: 700000 } },
          },
          {
            name: 'metax-c500-whole-card-pool',
            vendor: 'metax',
            fidelity: 'l1',
            model: 'MetaX-C500',
            driverVersion: '2.27.0',
            count: 2,
            resources: { physical: { memoryBytes: 64 * GiB, powerLimitMilliWatts: 350000 } },
          },
        ],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: {
        name: 'profile-kunlun-r300',
        labels: { 'app.kubernetes.io/managed-by': 'argocd' },
      },
      spec: {
        kernelLog: { mode: 'simulated', hostWriteAuthorized: false },
        acceleratorGroups: [
          {
            name: 'kunlun-r300-pool',
            vendor: 'kunlunxin',
            fidelity: 'l1',
            model: 'KunlunXin-R300',
            driverVersion: '4.0.21',
            count: 4,
            resources: { physical: { memoryBytes: 32 * GiB, powerLimitMilliWatts: 300000 } },
          },
        ],
      },
    },
  ];

  const nodePools: MockNodePool[] = [
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockNodePool',
      metadata: {
        name: 'pool-ascend-hami',
        labels: { 'kmockgpu.io/managed-by': 'kmockgpu-console' },
      },
      spec: {
        nodeSelector: { role: 'ascend-pool' },
        profileRef: 'profile-ascend-910b4-hami',
        paused: false,
      },
      status: {
        matchedNodes: ['gpu-node-02'],
        syncedNodes: ['gpu-node-02'],
        conflictedNodes: [],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockNodePool',
      metadata: {
        name: 'pool-kunlun-edge',
        labels: { 'app.kubernetes.io/managed-by': 'argocd' },
      },
      spec: {
        nodeSelector: { role: 'kunlun-edge' },
        profileRef: 'profile-kunlun-r300',
        paused: false,
      },
      status: {
        matchedNodes: ['gpu-node-05'],
        syncedNodes: ['gpu-node-05'],
        conflictedNodes: [],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockNodePool',
      metadata: {
        name: 'node-gpu-node-01',
        labels: {
          'kmockgpu.io/managed-by': 'kmockgpu-console',
          'kmockgpu.io/binding-mode': 'per-node',
          'kmockgpu.io/target-node': 'gpu-node-01',
        },
        annotations: {
          'kmockgpu.io/target-node': 'gpu-node-01',
        },
      },
      spec: {
        nodeSelector: { 'kubernetes.io/hostname': 'gpu-node-01' },
        profileRef: 'node-gpu-node-01',
        paused: false,
      },
      status: {
        matchedNodes: ['gpu-node-01'],
        syncedNodes: ['gpu-node-01'],
        conflictedNodes: [],
      },
    },
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockNodePool',
      metadata: {
        name: 'node-gpu-node-03',
        labels: {
          'kmockgpu.io/managed-by': 'kmockgpu-console',
          'kmockgpu.io/binding-mode': 'per-node',
          'kmockgpu.io/target-node': 'gpu-node-03',
        },
        annotations: {
          'kmockgpu.io/target-node': 'gpu-node-03',
        },
      },
      spec: {
        nodeSelector: { 'kubernetes.io/hostname': 'gpu-node-03' },
        profileRef: 'profile-mixed-h100-metax',
        paused: false,
      },
      status: {
        matchedNodes: ['gpu-node-03'],
        syncedNodes: ['gpu-node-03'],
        conflictedNodes: [],
      },
    },
  ];

  const faultPolicies: MockFaultPolicy[] = [
    {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockFaultPolicy',
      metadata: {
        name: 'drill-ascend-card2-lost',
        labels: { 'kmockgpu.io/managed-by': 'kmockgpu-console' },
      },
      spec: {
        enabled: true,
        nodeNames: ['gpu-node-02'],
        deviceSelector: { vendor: 'ascend', slotKeys: ['card-2'] },
        faultType: 'device_lost',
        action: 'inject',
        duration: '30m',
      },
      status: {
        phase: 'Active',
        activeNodes: ['gpu-node-02'],
        appliedFaults: [
          {
            nodeName: 'gpu-node-02',
            deviceUID: n2Devices[2].uid,
            faultType: 'device_lost',
            sequence: 1,
            appliedAt: now,
          },
        ],
      },
    },
  ];

  return {
    authMode: 'none',
    authenticated: true,
    nodes,
    profiles,
    nodePools,
    faultPolicies,
    deviceBaselines,
    faultExpiryMs: {
      'drill-ascend-card2-lost': nowMs + 30 * 60 * 1000,
    },
  };
}
