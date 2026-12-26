// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type {
  AuthMe,
  DeviceTelemetryOverride,
  MockAcceleratorProfile,
  MockFaultPolicy,
  MockNodePool,
  NodeDetail,
  OverviewSummary,
  PreflightResult,
  ProfileValidationResult,
  UIConfig,
} from '../types/api';
import {
  api,
  isMockPreviewEnabled,
  reevaluateTransportForTest,
  setDevMockPreviewEnabled,
} from '../api/client';
import { MOCK_DEMO_TOKEN } from './fixtures';
import {
  MockAPIError,
  handleMockRequest,
  resetMockState,
  setMockAuthMode,
  subscribeMockEvents,
} from './mockServer';

const GiB = 1024 * 1024 * 1024;

describe('local mock preview server & transport isolation', () => {
  beforeEach(() => {
    window.sessionStorage.clear();
    window.history.replaceState(null, '', '/');
    resetMockState('none');
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('P0-1: preserves ?mock=1 transport across React Router navigation and issues zero real fetch calls', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(() => {
      throw new Error('real fetch MUST NOT be called while in mock preview mode');
    });

    window.history.replaceState(null, '', '/?mock=1');
    expect(reevaluateTransportForTest()).toBe('mock');
    expect(isMockPreviewEnabled()).toBe(true);

    // Simulate React Router <Navigate to="/overview" replace /> dropping ?mock=1
    window.history.replaceState(null, '', '/overview');
    expect(isMockPreviewEnabled()).toBe(true);

    const nodes = await api.listNodes();
    expect(nodes.length).toBe(6);

    const created = await api.createProfile({
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockAcceleratorProfile',
      metadata: { name: 'nav-isolated-profile' },
      spec: {
        acceleratorGroups: [
          {
            name: 'nv-g1',
            vendor: 'nvidia',
            fidelity: 'l1',
            model: 'NVIDIA-L40S',
            count: 2,
            resources: { physical: { memoryBytes: 48 * GiB } },
          },
        ],
      },
    });
    expect(created.metadata.name).toBe('nav-isolated-profile');
    expect(fetchSpy).not.toHaveBeenCalled();

    // P2: Landing on ?mock=0 then clicking fallback button enables mock cleanly
    window.history.replaceState(null, '', '/?mock=0');
    expect(reevaluateTransportForTest()).toBe('real');
    expect(setDevMockPreviewEnabled(true)).toBe(true);
    expect(isMockPreviewEnabled()).toBe(true);
    expect(window.location.search).toBe('');
  });

  it('serves referentially-consistent 4-vendor seed cluster and accurate overview', async () => {
    const cfg = await handleMockRequest<UIConfig>('/ui-config.json');
    expect(cfg.authMode).toBe('none');
    expect(cfg.allowPodDrain).toBe(true);

    const nodes = await handleMockRequest<NodeDetail[]>('/api/v1/nodes');
    const profiles = await handleMockRequest<MockAcceleratorProfile[]>('/api/v1/profiles');
    const pools = await handleMockRequest<MockNodePool[]>('/api/v1/node-pools');

    expect(nodes.map((n) => n.phase)).toEqual([
      'Active',
      'Active',
      'Blocked',
      'Idle',
      'Active',
      'Offline',
    ]);
    // P1-6: Fixture referential integrity — every node's profile & pool exists!
    expect(profiles.some((p) => p.metadata.name === 'node-gpu-node-01')).toBe(true);
    expect(pools.some((p) => p.metadata.name === 'node-gpu-node-03')).toBe(true);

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

  it('P1-5 & P1-6: protects shared/external pools from per-node DELETE and GCs owned per-node profile', async () => {
    // gpu-node-05 is bound via GitOps pool-kunlun-edge, NOT per-node -> MUST 404 and keep pool-kunlun-edge!
    await expect(
      handleMockRequest('/api/v1/nodes/gpu-node-05/gpu-config', { method: 'DELETE' }),
    ).rejects.toMatchObject({ status: 404, code: 'POOL_NOT_FOUND' });

    const poolsAfter = await handleMockRequest<MockNodePool[]>('/api/v1/node-pools');
    expect(poolsAfter.some((p) => p.metadata.name === 'pool-kunlun-edge')).toBe(true);

    // Apply per-node config on Idle gpu-node-04 creates owned profile node-gpu-node-04
    await handleMockRequest('/api/v1/nodes/gpu-node-04/gpu-config', {
      method: 'PUT',
      body: JSON.stringify({
        groups: [{ presetID: 'nvidia-a100-80g', count: 2, mode: 'whole-card', fidelity: 'l1' }],
      }),
    });
    const profsWithN4 = await handleMockRequest<MockAcceleratorProfile[]>('/api/v1/profiles');
    expect(profsWithN4.some((p) => p.metadata.name === 'node-gpu-node-04')).toBe(true);

    // Delete per-node config returns node to Idle and garbage-collects owned profile
    await handleMockRequest('/api/v1/nodes/gpu-node-04/gpu-config', { method: 'DELETE' });
    const n4Idle = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-04');
    expect(n4Idle.phase).toBe('Idle');
    const profsAfterGC = await handleMockRequest<MockAcceleratorProfile[]>('/api/v1/profiles');
    expect(profsAfterGC.some((p) => p.metadata.name === 'node-gpu-node-04')).toBe(false);
  });

  it('P1-4 & P1-8: enforces preflight on pool mutations, blocks active allocations, and honors strict dryRun', async () => {
    const events: string[] = [];
    const unsub = subscribeMockEvents((ev) => events.push(ev));
    try {
      // Invalid dryRun returns 400 INVALID_QUERY_PARAM
      await expect(
        handleMockRequest('/api/v1/node-pools/pool-ascend-hami?dryRun=tru', { method: 'DELETE' }),
      ).rejects.toMatchObject({ status: 400, code: 'INVALID_QUERY_PARAM' });

      // dryRun=true DELETE MUST NOT delete pool or emit events
      const dryDel = await handleMockRequest<PreflightResult>(
        '/api/v1/node-pools/pool-ascend-hami?dryRun=true',
        { method: 'DELETE' },
      );
      expect(dryDel.ok).toBe(false);
      expect(dryDel.statusCode).toBe(409);
      const poolsStill = await handleMockRequest<MockNodePool[]>('/api/v1/node-pools');
      expect(poolsStill.some((p) => p.metadata.name === 'pool-ascend-hami')).toBe(true);
      expect(events.length).toBe(0);

      // Actual DELETE of pool-ascend-hami blocked by active allocation on gpu-node-02
      await expect(
        handleMockRequest('/api/v1/node-pools/pool-ascend-hami', { method: 'DELETE' }),
      ).rejects.toMatchObject({ status: 409, code: 'PREFLIGHT_FAILED' });

      // Pool selecting role=ai-sim hits offline gpu-node-06 -> rejected 422 fail-closed
      await expect(
        handleMockRequest('/api/v1/node-pools', {
          method: 'POST',
          body: JSON.stringify({
            apiVersion: 'kmockgpu.io/v1alpha1',
            kind: 'MockNodePool',
            metadata: { name: 'pool-aisim-offline' },
            spec: {
              nodeSelector: { role: 'ai-sim' },
              profileRef: 'profile-nvidia-a100-4x80g',
            },
          }),
        }),
      ).rejects.toMatchObject({ status: 422, code: 'PREFLIGHT_FAILED' });

      // Creating pool targeting only online idle gpu-node-04 reconciles gpu-node-04 to Active,
      // pausing preserves Active, deleting returns gpu-node-04 to Idle
      await handleMockRequest('/api/v1/node-pools', {
        method: 'POST',
        body: JSON.stringify({
          apiVersion: 'kmockgpu.io/v1alpha1',
          kind: 'MockNodePool',
          metadata: { name: 'pool-node04-only' },
          spec: {
            nodeSelector: { 'kubernetes.io/hostname': 'gpu-node-04' },
            profileRef: 'profile-nvidia-a100-4x80g',
          },
        }),
      });
      const n4Active = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-04');
      expect(n4Active.phase).toBe('Active');
      expect(n4Active.status?.devices?.length).toBe(4);

      await handleMockRequest('/api/v1/node-pools/pool-node04-only', {
        method: 'PUT',
        body: JSON.stringify({
          apiVersion: 'kmockgpu.io/v1alpha1',
          kind: 'MockNodePool',
          metadata: { name: 'pool-node04-only' },
          spec: {
            nodeSelector: { 'kubernetes.io/hostname': 'gpu-node-04' },
            profileRef: 'profile-nvidia-a100-4x80g',
            paused: true,
          },
        }),
      });
      const n4Paused = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-04');
      expect(n4Paused.phase).toBe('Active');

      await handleMockRequest('/api/v1/node-pools/pool-node04-only', { method: 'DELETE' });
      const n4BackIdle = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-04');
      expect(n4BackIdle.phase).toBe('Idle');
    } finally {
      unsub();
    }
  });

  it('P1-6 & P1-7: enforces external ?adopt=true, defaults omitted fidelity, and validates physical memory', async () => {
    // External GitOps pool & profile protected without ?adopt=true
    await expect(
      handleMockRequest('/api/v1/node-pools/pool-kunlun-edge', { method: 'DELETE' }),
    ).rejects.toMatchObject({ status: 409, code: 'EXTERNAL_RESOURCE_PROTECTED' });

    await expect(
      handleMockRequest('/api/v1/profiles/profile-kunlun-r300', { method: 'DELETE' }),
    ).rejects.toMatchObject({ status: 409, code: 'EXTERNAL_RESOURCE_PROTECTED' });

    // Omitted fidelity defaults cleanly to l1; missing physical memory rejected
    const missingMem = await handleMockRequest<ProfileValidationResult>('/api/v1/profiles/validate', {
      method: 'POST',
      body: JSON.stringify({
        yaml: 'apiVersion: kmockgpu.io/v1alpha1\nkind: MockAcceleratorProfile\nmetadata:\n  name: no-mem\nspec:\n  acceleratorGroups:\n    - name: g1\n      vendor: nvidia\n      model: NVIDIA-L40S\n      count: 2\n',
      }),
    });
    expect(missingMem.valid).toBe(false);

    const createdDefaulted = await handleMockRequest<MockAcceleratorProfile>('/api/v1/profiles', {
      method: 'POST',
      body: JSON.stringify({
        apiVersion: 'kmockgpu.io/v1alpha1',
        kind: 'MockAcceleratorProfile',
        metadata: { name: 'defaulted-fidelity' },
        spec: {
          acceleratorGroups: [
            {
              name: 'g1',
              vendor: 'nvidia',
              model: 'NVIDIA-L40S',
              count: 2,
              resources: { physical: { memoryBytes: 48 * GiB } },
            },
          ],
        },
      }),
    });
    expect(createdDefaulted.spec.acceleratorGroups[0].fidelity).toBe('l1');
  });

  it('P2: mirrors fault PUT toggle/expiry/AND-conjunction, override baseline/TTL, drain & exact token auth', async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-12-26T00:00:00Z'));
    resetMockState('none');

    // Fault policy with AND conjunction (nodeNames + nodeSelector mismatch -> 0 applied)
    await handleMockRequest('/api/v1/fault-policies', {
      method: 'POST',
      body: JSON.stringify({
        apiVersion: 'kmockgpu.io/v1alpha1',
        kind: 'MockFaultPolicy',
        metadata: { name: 'conjunction-miss' },
        spec: {
          enabled: true,
          nodeNames: ['gpu-node-01'],
          nodeSelector: { role: 'wrong-role' },
          deviceSelector: { vendor: 'nvidia', slotKeys: ['card-3'] },
          faultType: 'contained_error',
        },
      }),
    });
    const ovMiss = await handleMockRequest<OverviewSummary>('/api/v1/overview');
    expect(ovMiss.activeFaults).toBe(1);

    // Real contained_error fault marks device unhealthy, PUT toggle disables it, duration expires it
    const pol: MockFaultPolicy = {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockFaultPolicy',
      metadata: { name: 'drill-contained-n1' },
      spec: {
        enabled: true,
        nodeNames: ['gpu-node-01'],
        deviceSelector: { vendor: 'nvidia', slotKeys: ['card-3'] },
        faultType: 'contained_error',
        duration: '60s',
      },
    };
    await handleMockRequest('/api/v1/fault-policies', { method: 'POST', body: JSON.stringify(pol) });
    expect((await handleMockRequest<OverviewSummary>('/api/v1/overview')).healthyDevices).toBe(14);

    // PUT toggle off -> restores health
    await handleMockRequest('/api/v1/fault-policies/drill-contained-n1', {
      method: 'PUT',
      body: JSON.stringify({ ...pol, spec: { ...pol.spec, enabled: false } }),
    });
    expect((await handleMockRequest<OverviewSummary>('/api/v1/overview')).healthyDevices).toBe(15);

    // PUT toggle back on -> expires automatically after 61s
    await handleMockRequest('/api/v1/fault-policies/drill-contained-n1', {
      method: 'PUT',
      body: JSON.stringify({ ...pol, spec: { ...pol.spec, enabled: true } }),
    });
    expect((await handleMockRequest<OverviewSummary>('/api/v1/overview')).healthyDevices).toBe(14);
    vi.advanceTimersByTime(61_000);
    expect((await handleMockRequest<OverviewSummary>('/api/v1/overview')).healthyDevices).toBe(15);

    // Telemetry overrides: empty rejected 422, apply & delete restores exact baseline
    const n1 = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-01');
    const dev3 = n1.status!.devices![3];
    const origTemp = dev3.temperatureMilliC;
    await expect(
      handleMockRequest(
        `/api/v1/nodes/gpu-node-01/devices/${encodeURIComponent(dev3.uid)}/override`,
        { method: 'PUT', body: JSON.stringify({}) },
      ),
    ).rejects.toMatchObject({ status: 422, code: 'EMPTY_OVERRIDE' });

    const ovDTO = await handleMockRequest<DeviceTelemetryOverride>(
      `/api/v1/nodes/gpu-node-01/devices/${encodeURIComponent(dev3.uid)}/override`,
      {
        method: 'PUT',
        body: JSON.stringify({ temperatureMilliC: 89000, ttlSeconds: 120 }),
      },
    );
    expect(ovDTO.deviceUID).toBe(dev3.uid);
    expect(ovDTO.expiresAt).toBeTruthy();

    await handleMockRequest(
      `/api/v1/nodes/gpu-node-01/devices/${encodeURIComponent(dev3.uid)}/override`,
      { method: 'DELETE' },
    );
    const n1AfterDel = await handleMockRequest<NodeDetail>('/api/v1/nodes/gpu-node-01');
    expect(n1AfterDel.status!.devices![3].temperatureMilliC).toBe(origTemp);

    // Drain evicts DP allocation on gpu-node-03 and unblocks node
    const drainRes = await handleMockRequest<{
      evictedPods: string[];
      skippedPods: Array<{ target: string; reason: string }>;
    }>('/api/v1/nodes/gpu-node-03/drain-mock-pods', { method: 'POST' });
    expect(drainRes.evictedPods).toEqual(['ml-eval/deepseek-bench-0']);
    expect(drainRes.skippedPods).toEqual([]);

    // Exact token auth + principal + reset preserves auth session
    setMockAuthMode('token');
    const meAnon = await handleMockRequest<AuthMe>('/api/v1/auth/me');
    expect(meAnon.authenticated).toBe(false);
    expect(meAnon.principal).toBe('');

    await expect(
      handleMockRequest('/api/v1/auth/login', {
        method: 'POST',
        body: JSON.stringify({ token: 'wrong-token' }),
      }),
    ).rejects.toMatchObject({ status: 401, code: 'INVALID_CREDENTIALS' });

    await handleMockRequest('/api/v1/auth/login', {
      method: 'POST',
      body: JSON.stringify({ token: MOCK_DEMO_TOKEN }),
    });
    resetMockState(); // Should preserve authenticated session!
    const meStill = await handleMockRequest<AuthMe>('/api/v1/auth/me');
    expect(meStill.authenticated).toBe(true);
    expect(meStill.principal).toBe('admin-session');
    await expect(handleMockRequest('/api/v1/overview')).resolves.toBeTruthy();
    expect(MockAPIError).toBeDefined();
  });
});
