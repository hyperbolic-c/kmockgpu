import { Alert, List, Progress, Space, Tag, Typography } from 'antd';
import { CheckCircleFilled, CloseCircleFilled } from '@ant-design/icons';
import type { PreflightResult } from '../types/api';
import { formatBytes } from '../api/client';

export function PreflightPanel({ result }: { result: PreflightResult | null }) {
  if (!result) return null;

  const pct =
    result.budgetLimitBytes > 0
      ? Math.min(100, Math.round((result.worstCaseProtoBytes / result.budgetLimitBytes) * 100))
      : 0;

  return (
    <Space direction="vertical" style={{ width: '100%' }} size="small">
      <Alert
        type={result.ok ? 'success' : 'error'}
        showIcon
        message={
          result.ok
            ? `已完成 ${result.checks.length} 项预检且全部通过，可安全下发`
            : '预检未通过（Fail-Closed 拦截）'
        }
        description={
          result.requiresDrain && result.blockingPods?.length
            ? `检测到 ${result.blockingPods.length} 个活动 GPU Pod 正在占用该节点，须先排空负载后再修改或移除配置。`
            : undefined
        }
      />

      {result.matchedNodes && result.matchedNodes.length > 0 && (
        <Alert
          type="info"
          message={`命中节点 (${result.matchedNodes.length})`}
          description={result.matchedNodes.join(', ')}
        />
      )}

      {result.conflictedNodes && result.conflictedNodes.length > 0 && (
        <Alert
          type="error"
          message="节点池重叠冲突"
          description={result.conflictedNodes
            .map((c) => `${c.nodeName}: [${c.pools.join(', ')}]`)
            .join(' ; ')}
        />
      )}

      {result.budgetLimitBytes > 0 && (
        <div>
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
            ListAndWatch 最坏态 Proto 预算：{formatBytes(result.worstCaseProtoBytes)} /{' '}
            {formatBytes(result.budgetLimitBytes)}
          </Typography.Text>
          <Progress
            percent={pct}
            size="small"
            status={pct >= 100 ? 'exception' : pct >= 80 ? 'active' : 'normal'}
          />
        </div>
      )}

      <List
        size="small"
        bordered
        dataSource={result.checks}
        renderItem={(c) => (
          <List.Item>
            <Space align="start">
              {c.passed ? (
                <CheckCircleFilled style={{ color: '#52c41a', marginTop: 4 }} />
              ) : (
                <CloseCircleFilled style={{ color: '#ff4d4f', marginTop: 4 }} />
              )}
              <div>
                <Space size={6}>
                  <Typography.Text strong>{c.name}</Typography.Text>
                  {c.code && <Tag color="red">{c.code}</Tag>}
                </Space>
                <div style={{ fontSize: 12, color: '#595959' }}>{c.message}</div>
              </div>
            </Space>
          </List.Item>
        )}
      />

      {result.blockingPods && result.blockingPods.length > 0 && (
        <Alert
          type="warning"
          message="占用中的活动 GPU Pod"
          description={result.blockingPods
            .map((p) => `${p.namespace || 'default'}/${p.podName} (${p.containerName})`)
            .join(', ')}
        />
      )}
    </Space>
  );
}
