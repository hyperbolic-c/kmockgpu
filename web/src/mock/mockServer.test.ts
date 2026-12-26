import { beforeEach, describe, expect, it } from 'vitest';
import type {
  MockAcceleratorProfile,
  MockFaultPolicy,
  MockNodePool,
  NodeDetail,
  OverviewSummary,
  PreflightResult,
  ProfileValidationResult,
  UIConfig,
} from '../types/api';
import { MOCK_DEMO_TOKEN } from './fixtures';
import {
  MockAPIError,
  handleMockRequest,
  resetMockState,
  setMockAuthMode,
  subscribeMockEvents,
} from './mockServer';

describe('local mock preview server', () => {
  beforeEach(() => {
    resetMockState('none');
  });

  it('serves 4-vendor multi-state seed cluster and recomputes overview accurately', async () => {
    const cfg = await handleMockRequest<UIConfig>('/ui-config.json');
    expect(cfg.authMode).toBe('none');
    expect(cfg.allowPodDrain).toBe(true);

    const nodes = await handleMockRequest<NodeDetail[]>('/api/v1/nodes');
    expect(nodes.length).toBe(6);
    expect(nodes.map((n) => n.phase)).toEqual([
      'Active',
      'Active',
      'Blocked',
      'Idle',
      'Active',
      'Offline',
    ]);

    const ov = await handleMockRequest<OverviewSummary>('/api/v1/overview');
    expect(ov.totalNodes).toBe(6);
    expect(ov.idleNodes).toBe(1);
    expect(ov.blockedNodes).toBe(1);
    expect(ov.offlineNodes).toBe(1);
    expect(ov.totalDevices).toBe(16);
    expect(ov.healthyDevices).toBe(15);
    expect(ov.activeFaults).toBe(1);
    expect(Object.keys(ov.byVendor).sort()).toEqual(['ascend', 'kunlunxin', 'metax', 'nvidia']);
  });

  it('supports Idle -> Active GPU assignment, active Pod 409 blocking, drain, and return to Idle', async () => {
    const events: string[] = [];
    const unsub = subscribeMockEvents((ev) => events.push(ev));
    try {
      // 1. Dry-run & apply 2x A100 on Idle gpu-node-04
      const dry = await handleMockRequest<PreflightResult>(
        '/api/v1/nodes/gpu-node-04/gpu-config?dryRun=true',
        {
          method: 'PUT',
          body: JSON.stringify({
            groups: [{ presetID: 'nvidia-a100-80g', count: 2, mode: 'whole-card', fidelity: 'l1' }],
          }),
        },
      );
      expect(dry.ok).toBe(true);

      await handleMockRequest('/api/v1/nodes/gpu-node-04/gpu-config', {
        method: 'PUT',
        body: JSON.stringify({
          groups: [{ presetID: 'nvidia-a100-80g', count: 2, mode: 'whole-card', fidelity: 'l1' }],
        }),
      });
      const n4 = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-04');
      expect(n4.phase).toBe('Active');
      expect(n4.status?.devices?.length).toBe(2);

      // 2. Blocked gpu-node-03 rejects mutation with 409 until drained
      await expect(
        handleMockRequest('/api/v1/nodes/gpu-node-03/gpu-config', {
          method: 'PUT',
          body: JSON.stringify({
            groups: [{ presetID: 'nvidia-a100-80g', count: 2, mode: 'whole-card', fidelity: 'l1' }],
          }),
        }),
      ).rejects.toMatchObject({ status: 409, code: 'PREFLIGHT_FAILED' });

      const drained = await handleMockRequest<{ evictedPods: string[] }>(
        '/api/v1/nodes/gpu-node-03/drain-mock-pods',
        { method: 'POST' },
      );
      expect(drained.evictedPods).toEqual(['ml-eval/deepseek-bench-0']);

      // 3. Remove config on gpu-node-04 returns to Idle
      await handleMockRequest('/api/v1/nodes/gpu-node-04/gpu-config', { method: 'DELETE' });
      const n4Idle = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-04');
      expect(n4Idle.phase).toBe('Idle');
      expect(n4Idle.status?.devices?.length).toBe(0);
      expect(events).toContain('node.config.updated');
      expect(events).toContain('node.drained');
      expect(events).toContain('node.config.deleted');
    } finally {
      unsub();
    }
  });

  it('rejects L2 on non-NRI node and offline node fail-closed', async () => {
    const noNri = await handleMockRequest<PreflightResult>(
      '/api/v1/nodes/gpu-node-05/gpu-config?dryRun=true',
      {
        method: 'PUT',
        body: JSON.stringify({
          groups: [{ presetID: 'nvidia-a100-80g', count: 2, mode: 'whole-card', fidelity: 'l2' }],
        }),
      },
    );
    expect(noNri.ok).toBe(false);
    expect(noNri.statusCode).toBe(422);

    const offline = await handleMockRequest<PreflightResult>(
      '/api/v1/nodes/gpu-node-06/gpu-config?dryRun=true',
      {
        method: 'PUT',
        body: JSON.stringify({
          groups: [{ presetID: 'nvidia-a100-80g', count: 2, mode: 'whole-card', fidelity: 'l1' }],
        }),
      },
    );
    expect(offline.ok).toBe(false);
    expect(offline.statusCode).toBe(422);
  });

  it('reflects fault policy injection/toggle/delete and device telemetry overrides live', async () => {
    const pol: MockFaultPolicy = {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockFaultPolicy',
      metadata: { name: 'mock-drill-n1-card3' },
      spec: {
        enabled: true,
        nodeNames: ['gpu-node-01'],
        deviceSelector: { vendor: 'nvidia', slotKeys: ['card-3'] },
        faultType: 'driver_init_fail',
      },
    };
    await handleMockRequest('/api/v1/fault-policies', {
      method: 'POST',
      body: JSON.stringify(pol),
    });

    const ovAfterInject = await handleMockRequest<OverviewSummary>('/api/v1/overview');
    expect(ovAfterInject.activeFaults).toBe(2);
    expect(ovAfterInject.healthyDevices).toBe(14);

    // Override device temperature & power
    const n1 = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-01');
    const dev3 = n1.status!.devices![3];
    await handleMockRequest(
      `/api/v1/nodes/gpu-node-01/devices/${encodeURIComponent(dev3.uid)}/override`,
      {
        method: 'PUT',
        body: JSON.stringify({ temperatureMilliC: 88000, powerUsageMilliWatts: 390000 }),
      },
    );
    const n1AfterOv = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-01');
    expect(n1AfterOv.status!.devices![3].temperatureMilliC).toBe(88000);
    expect(n1AfterOv.status!.devices![3].hasOverride).toBe(true);

    // Delete fault restores health
    await handleMockRequest('/api/v1/fault-policies/mock-drill-n1-card3', { method: 'DELETE' });
    const ovAfterDel = await handleMockRequest<OverviewSummary>('/api/v1/overview');
    expect(ovAfterDel.activeFaults).toBe(1);
    expect(ovAfterDel.healthyDevices).toBe(15);
  });

  it('validates Profile YAML, detects NodePool overlap conflicts, and supports token login preview', async () => {
    const badYaml = await handleMockRequest<ProfileValidationResult>('/api/v1/profiles/validate', {
      method: 'POST',
      body: JSON.stringify({
        yaml: 'apiVersion: kmockgpu.io/v1alpha1\nkind: MockAcceleratorProfile\nmetadata:\n  name: bad-l2\nspec:\n  acceleratorGroups:\n    - name: mx\n      vendor: metax\n      fidelity: l2\n      model: MetaX-C500\n      count: 2\n',
      }),
    });
    expect(badYaml.valid).toBe(false);

    const newProf: MockAcceleratorProfile = {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: { name: 'preview-profile' },
      spec: {
        acceleratorGroups: [
          { name: 'g1', vendor: 'nvidia', fidelity: 'l1', model: 'NVIDIA-L40S', count: 2 },
        ],
      },
    };
    await handleMockRequest('/api/v1/profiles', { method: 'POST', body: JSON.stringify(newProf) });

    // Overlap with pool-ascend-hami (role=ascend-pool)
    const overlapPool: MockNodePool = {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockNodePool',
      metadata: { name: 'overlap-pool' },
      spec: { nodeSelector: { role: 'ascend-pool' }, profileRef: 'preview-profile' },
    };
    const prev = await handleMockRequest<PreflightResult>('/api/v1/node-pools/preview', {
      method: 'POST',
      body: JSON.stringify(overlapPool),
    });
    expect(prev.ok).toBe(false);
    expect(prev.statusCode).toBe(409);

    // Token auth preview mode
    setMockAuthMode('token');
    await expect(handleMockRequest('/api/v1/overview')).rejects.toBeInstanceOf(MockAPIError);
    await handleMockRequest('/api/v1/auth/login', {
      method: 'POST',
      body: JSON.stringify({ token: MOCK_DEMO_TOKEN }),
    });
    const ov = await handleMockRequest<OverviewSummary>('/api/v1/overview');
    expect(ov.totalNodes).toBe(6);
  });
});
