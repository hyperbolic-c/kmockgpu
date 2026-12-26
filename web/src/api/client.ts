import { useEffect, useState } from 'react';
import type {
  AuthMe,
  GroupBuildRequest,
  MockAcceleratorProfile,
  MockFaultPolicy,
  MockNodePool,
  NodeDetail,
  NodeGPUConfigApplyResult,
  NodeGPUConfigDeleteResult,
  OverviewSummary,
  PreflightResult,
  Preset,
  ProfileValidationResult,
  UIConfig,
} from '../types/api';

const MOCK_BUILD_ENABLED = import.meta.env.VITE_MOCK_PREVIEW === 'true';
const DEV_MOCK_CAPABLE = import.meta.env.DEV;
const DEV_MOCK_STORAGE_KEY = 'kmockgpu_dev_mock_preview';

export function isMockPreviewCapable(): boolean {
  return MOCK_BUILD_ENABLED || DEV_MOCK_CAPABLE;
}

export function isMockPreviewEnabled(): boolean {
  if (MOCK_BUILD_ENABLED) {
    return true;
  }
  if (!DEV_MOCK_CAPABLE) {
    return false;
  }
  if (typeof window !== 'undefined') {
    const q = new URLSearchParams(window.location.search).get('mock');
    if (q === '1' || q === 'true') return true;
    if (q === '0' || q === 'false') return false;
    try {
      return window.sessionStorage.getItem(DEV_MOCK_STORAGE_KEY) === '1';
    } catch {
      return false;
    }
  }
  return false;
}

export function setDevMockPreviewEnabled(enabled: boolean): void {
  if (!DEV_MOCK_CAPABLE || typeof window === 'undefined') return;
  try {
    if (enabled) {
      window.sessionStorage.setItem(DEV_MOCK_STORAGE_KEY, '1');
    } else {
      window.sessionStorage.removeItem(DEV_MOCK_STORAGE_KEY);
    }
  } catch {
    // ignore storage errors in restricted environments
  }
}

export async function resetMockPreviewData(): Promise<void> {
  if (
    (import.meta.env.VITE_MOCK_PREVIEW === 'true' || import.meta.env.DEV) &&
    isMockPreviewEnabled()
  ) {
    const mod = await import('../mock/mockServer');
    mod.resetMockState();
  }
}

export async function toggleMockPreviewAuthMode(mode: 'token' | 'none'): Promise<void> {
  if (
    (import.meta.env.VITE_MOCK_PREVIEW === 'true' || import.meta.env.DEV) &&
    isMockPreviewEnabled()
  ) {
    const mod = await import('../mock/mockServer');
    mod.setMockAuthMode(mode);
  }
}

let onUnauthorizedHandler: (() => void) | null = null;

export function setUnauthorizedHandler(fn: (() => void) | null) {
  onUnauthorizedHandler = fn;
}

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
  if (
    (import.meta.env.VITE_MOCK_PREVIEW === 'true' || import.meta.env.DEV) &&
    isMockPreviewEnabled()
  ) {
    const mod = await import('../mock/mockServer');
    try {
      return await mod.handleMockRequest<T>(path, init);
    } catch (err) {
      if (err instanceof mod.MockAPIError) {
        if (err.status === 401 && path !== '/api/v1/auth/login' && onUnauthorizedHandler) {
          onUnauthorizedHandler();
        }
        throw new APIError(err.status, err.code, err.message, err.details);
      }
      throw err;
    }
  }

  const res = await fetch(path, {
    credentials: 'same-origin',
    headers: {
      'Content-Type': 'application/json',
      'X-Requested-With': 'kmockgpu-ui',
      ...(init?.headers ?? {}),
    },
    ...init,
  });

  const body = await res.json().catch(() => null);
  if (!res.ok) {
    if (res.status === 401 && path !== '/api/v1/auth/login' && onUnauthorizedHandler) {
      onUnauthorizedHandler();
    }
    const err = body?.error;
    throw new APIError(
      res.status,
      err?.code ?? `HTTP_${res.status}`,
      err?.message ?? res.statusText,
      err?.details,
    );
  }
  if (!body || typeof body !== 'object' || !('data' in body)) {
    throw new APIError(res.status, 'MALFORMED_RESPONSE', 'Server returned unexpected JSON envelope');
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

  dryRunNodeGPUConfig: (
    nodeName: string,
    payload: { profileRef?: string; groups?: GroupBuildRequest[]; randomSeed?: number },
  ) =>
    request<PreflightResult>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/gpu-config?dryRun=true`,
      { method: 'PUT', body: JSON.stringify(payload) },
    ),

  setNodeGPUConfig: (
    nodeName: string,
    payload: { profileRef?: string; groups?: GroupBuildRequest[]; randomSeed?: number },
  ) =>
    request<NodeGPUConfigApplyResult>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/gpu-config`,
      { method: 'PUT', body: JSON.stringify(payload) },
    ),

  dryRunDeleteNodeGPUConfig: (nodeName: string) =>
    request<PreflightResult>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/gpu-config?dryRun=true`,
      { method: 'DELETE' },
    ),

  deleteNodeGPUConfig: (nodeName: string) =>
    request<NodeGPUConfigDeleteResult>(
      `/api/v1/nodes/${encodeURIComponent(nodeName)}/gpu-config`,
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
    if (
      (import.meta.env.VITE_MOCK_PREVIEW === 'true' || import.meta.env.DEV) &&
      isMockPreviewEnabled()
    ) {
      let cancelled = false;
      let unsub: (() => void) | null = null;
      setConnected(true);
      void import('../mock/mockServer').then((mod) => {
        if (cancelled) return;
        unsub = mod.subscribeMockEvents(onEvent);
      });
      return () => {
        cancelled = true;
        unsub?.();
        setConnected(false);
      };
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
