import { Tag } from 'antd';
import type { AgentPhase, VendorID } from '../types/api';

const VENDOR_META: Record<VendorID, { label: string; color: string }> = {
  nvidia: { label: 'NVIDIA', color: 'green' },
  ascend: { label: '华为昇腾', color: 'volcano' },
  metax: { label: '沐曦 MetaX', color: 'purple' },
  kunlunxin: { label: '昆仑芯', color: 'blue' },
};

const PHASE_META: Record<AgentPhase, { label: string; color: string }> = {
  Active: { label: 'Active 运行中', color: 'success' },
  Idle: { label: 'Idle 待机', color: 'default' },
  Reloading: { label: 'Reloading 重载中', color: 'processing' },
  Blocked: { label: 'Blocked 负载阻断', color: 'warning' },
  Error: { label: 'Error 异常', color: 'error' },
  Offline: { label: 'Offline 离线', color: 'default' },
};

export function VendorTag({ vendor }: { vendor: VendorID | string }) {
  const m = VENDOR_META[vendor as VendorID] ?? { label: vendor, color: 'default' };
  return <Tag color={m.color}>{m.label}</Tag>;
}

export function PhaseTag({ phase }: { phase: AgentPhase | string }) {
  const m = PHASE_META[phase as AgentPhase] ?? { label: phase, color: 'default' };
  return <Tag color={m.color}>{m.label}</Tag>;
}
