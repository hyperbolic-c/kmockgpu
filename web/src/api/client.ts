import { useEffect, useState } from 'react';
import type {
  AuthMe,
  GroupBuildRequest,
  MockAcceleratorProfile,
  MockFaultPolicy,
  MockNodePool,
  NodeDetail,
  OverviewSummary,
  PreflightResult,
  Preset,
  ProfileValidationResult,
  UIConfig,
} from '../types/api';

export class APIError extends Error {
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

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    credentials: 'same-origin',
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
    ...init,
  });

  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = body?.error;
    throw new APIError(
      res.status,
      err?.code ?? `HTTP_${res.status}`,
      err?.message ?? res.statusText,
      err?.details,
    );
  }
  return body.data as T;
}

export const api = {
  getUIConfig: () => request<UIConfig>('/ui-config.json'),
  getAuthMe: () => request<AuthMe>('/api/v1/auth/me'),
  login: (token: string) =>
    request<{ authenticated: boolean }>('/api/v1/auth/login', {
      method: 'POST',
      body: JSON.stringify({ token }),
    }),
  logout: () =>
    request<{ authenticated: boolean }>('/api/v1/auth/logout', { method: 'POST' }),

  getOverview: () => request<OverviewSummary>('/api/v1/overview'),
  listNodes: () => request<NodeDetail[]>('/api/v1/nodes'),
  getNode: (nodeName: string) =>
    request<NodeDetail>(`/api/v1/nodes/${encodeURIComponent(nodeName)}`),

  setNodeGPUConfig: (
    nodeName: string,
    payload: { profileRef?: string; groups?: GroupBuildRequest[]; randomSeed?: number },
    dryRun = false,
  ) =>
    request<PreflightResult & { nodeName?: string; poolName?: string; profileName?: string }>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/gpu-config${dryRun ? '?dryRun=true' : ''}`,
      { method: 'PUT', body: JSON.stringify(payload) },
    ),

  deleteNodeGPUConfig: (nodeName: string, dryRun = false) =>
    request<PreflightResult & { deletedPool?: string }>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/gpu-config${dryRun ? '?dryRun=true' : ''}`,
      { method: 'DELETE' },
    ),

  drainNodeMockPods: (nodeName: string) =>
    request<{ evictedPods: string[] }>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/drain-mock-pods`,
      { method: 'POST' },
    ),

  upsertDeviceOverride: (
    nodeName: string,
    deviceUID: string,
    payload: {
      temperatureMilliC?: number;
      powerUsageMilliWatts?: number;
      memoryUsedBytes?: number;
      computeUtilBP?: number;
      ttlSeconds?: number;
    },
  ) =>
    request(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/devices/${encodeURIComponent(deviceUID)}/override`,
      { method: 'PUT', body: JSON.stringify(payload) },
    ),

  deleteDeviceOverride: (nodeName: string, deviceUID: string) =>
    request(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/devices/${encodeURIComponent(deviceUID)}/override`,
      { method: 'DELETE' },
    ),

  listPresets: () => request<Preset[]>('/api/v1/catalog/presets'),
  listProfiles: () => request<MockAcceleratorProfile[]>('/api/v1/profiles'),
  createProfile: (profile: MockAcceleratorProfile) =>
    request<MockAcceleratorProfile>('/api/v1/profiles', {
      method: 'POST',
      body: JSON.stringify(profile),
    }),
  updateProfile: (name: string, profile: MockAcceleratorProfile) =>
    request<MockAcceleratorProfile>(`/api/v1/profiles/${encodeURIComponent(name)}`, {
      method: 'PUT',
      body: JSON.stringify(profile),
    }),
  deleteProfile: (name: string) =>
    request(`/api/v1/profiles/${encodeURIComponent(name)}`, { method: 'DELETE' }),
  validateProfile: (payload: { yaml?: string; profile?: MockAcceleratorProfile }) =>
    request<ProfileValidationResult>('/api/v1/profiles/validate', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  listNodePools: () => request<MockNodePool[]>('/api/v1/node-pools'),
  createNodePool: (pool: MockNodePool) =>
    request<MockNodePool>('/api/v1/node-pools', {
      method: 'POST',
      body: JSON.stringify(pool),
    }),
  updateNodePool: (name: string, pool: MockNodePool) =>
    request<MockNodePool>(`/api/v1/node-pools/${encodeURIComponent(name)}`, {
      method: 'PUT',
      body: JSON.stringify(pool),
    }),
  deleteNodePool: (name: string) =>
    request(`/api/v1/node-pools/${encodeURIComponent(name)}`, { method: 'DELETE' }),
  previewNodePool: (pool: MockNodePool) =>
    request<PreflightResult>('/api/v1/node-pools/preview', {
      method: 'POST',
      body: JSON.stringify(pool),
    }),

  listFaultPolicies: () => request<MockFaultPolicy[]>('/api/v1/fault-policies'),
  createFaultPolicy: (policy: MockFaultPolicy) =>
    request<MockFaultPolicy>('/api/v1/fault-policies', {
      method: 'POST',
      body: JSON.stringify(policy),
    }),
  updateFaultPolicy: (name: string, policy: MockFaultPolicy) =>
    request<MockFaultPolicy>(`/api/v1/fault-policies/${encodeURIComponent(name)}`, {
      method: 'PUT',
      body: JSON.stringify(policy),
    }),
  deleteFaultPolicy: (name: string) =>
    request(`/api/v1/fault-policies/${encodeURIComponent(name)}`, { method: 'DELETE' }),
};

export function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  const idx = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, idx);
  return `${val >= 100 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`;
}

export function useEventStream(enabled: boolean, onEvent: (eventType: string) => void): boolean {
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    if (!enabled) {
      setConnected(false);
      return;
    }
    const es = new EventSource('/api/v1/events/stream', { withCredentials: true });
    es.onopen = () => setConnected(true);
    es.onerror = () => setConnected(false);

    const eventTypes = [
      'node.config.updated',
      'node.config.deleted',
      'node.drained',
      'profile.changed',
      'pool.changed',
      'fault.changed',
      'override.changed',
    ];
    for (const t of eventTypes) {
      es.addEventListener(t, () => onEvent(t));
    }

    return () => {
      es.close();
      setConnected(false);
    };
  }, [enabled, onEvent]);

  return connected;
}
