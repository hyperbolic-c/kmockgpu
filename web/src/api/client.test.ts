import { describe, expect, it } from 'vitest';
import { APIError, formatBytes } from './client';
import { parseSelectorTextStrict } from '../pages/NodePoolsPage';

describe('formatBytes', () => {
  it('formats zero and multi-unit byte sizes cleanly', () => {
    expect(formatBytes(0)).toBe('0 B');
    expect(formatBytes(1024 * 1024)).toBe('1.0 MiB');
    expect(formatBytes(80 * 1024 * 1024 * 1024)).toBe('80.0 GiB');
    expect(formatBytes(3145728)).toBe('3.0 MiB');
  });
});

describe('APIError', () => {
  it('captures status, code, message, and details', () => {
    const err = new APIError(409, 'PREFLIGHT_FAILED', 'node overlap', { nodes: ['w1'] });
    expect(err.status).toBe(409);
    expect(err.code).toBe('PREFLIGHT_FAILED');
    expect(err.message).toBe('node overlap');
    expect(err.details).toEqual({ nodes: ['w1'] });
  });
});

describe('parseSelectorTextStrict', () => {
  it('parses valid key=value clauses', () => {
    expect(parseSelectorTextStrict('role=ai-sim, zone=az1')).toEqual({
      role: 'ai-sim',
      zone: 'az1',
    });
  });

  it('rejects malformed, empty, or duplicate selector clauses fail-closed', () => {
    expect(() => parseSelectorTextStrict('')).toThrow();
    expect(() => parseSelectorTextStrict('role=ai-sim, brokenclause')).toThrow();
    expect(() => parseSelectorTextStrict('role=a, role=b')).toThrow();
  });
});
