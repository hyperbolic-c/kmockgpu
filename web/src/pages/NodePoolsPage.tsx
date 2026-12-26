import { useRef, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Button,
  Card,
  Form,
  Input,
  Modal,
  Popconfirm,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Typography,
  message,
} from 'antd';
import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { APIError, api } from '../api/client';
import { PreflightPanel } from '../components/PreflightPanel';
import type { MockNodePool, PreflightResult } from '../types/api';

export function parseSelectorTextStrict(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const part of text.split(',')) {
    const trimmed = part.trim();
    if (!trimmed) continue;
    const eq = trimmed.indexOf('=');
    if (eq <= 0) {
      throw new Error(`无效的标签表达式 "${trimmed}"（格式必须为 key=value）`);
    }
    const k = trimmed.slice(0, eq).trim();
    const v = trimmed.slice(eq + 1).trim();
    if (!k) {
      throw new Error(`无效的标签键 "${trimmed}"`);
    }
    if (k in out) {
      throw new Error(`重复的标签键 "${k}"`);
    }
    out[k] = v;
  }
  if (Object.keys(out).length === 0) {
    throw new Error('至少需要一个合法的 key=value 标签选择器');
  }
  return out;
}

export function NodePoolsPage() {
  const queryClient = useQueryClient();
  const [modalOpen, setModalOpen] = useState(false);
  const [preview, setPreview] = useState<PreflightResult | null>(null);
  const [form] = Form.useForm();
  const previewSeqRef = useRef(0);

  const poolsQuery = useQuery({ queryKey: ['node-pools'], queryFn: api.listNodePools });
  const profilesQuery = useQuery({ queryKey: ['profiles'], queryFn: api.listProfiles });

  const buildPoolFromForm = async (): Promise<MockNodePool> => {
    const vals = await form.validateFields();
    return {
      apiVersion: 'kmockgpu.io/v1alpha1',
      kind: 'MockNodePool',
      metadata: { name: vals.name.trim() },
      spec: {
        profileRef: vals.profileRef,
        nodeSelector: parseSelectorTextStrict(vals.selectorText || ''),
        paused: Boolean(vals.paused),
      },
    };
  };

  const handlePreview = async () => {
    const seq = ++previewSeqRef.current;
    try {
      const pool = await buildPoolFromForm();
      const res = await api.previewNodePool(pool);
      if (previewSeqRef.current === seq) {
        setPreview(res);
      }
    } catch (err) {
      if (previewSeqRef.current === seq) {
        message.error(err instanceof Error ? err.message : '预览失败');
      }
    }
  };

  const handleCreate = async () => {
    try {
      const pool = await buildPoolFromForm();
      await api.createNodePool(pool);
      message.success(`节点池 ${pool.metadata.name} 已创建`);
      setModalOpen(false);
      setPreview(null);
      form.resetFields();
      void queryClient.invalidateQueries({ queryKey: ['node-pools'] });
      void queryClient.invalidateQueries({ queryKey: ['nodes'] });
    } catch (err) {
      if (err instanceof APIError && err.details) {
        setPreview(err.details as PreflightResult);
      }
      message.error(err instanceof Error ? err.message : '创建节点池失败');
    }
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <div>
          <Typography.Title level={4} style={{ margin: 0 }}>
            节点池管理 (MockNodePool)
          </Typography.Title>
          <Typography.Text type="secondary">
            通过标签选择器批量绑定多台节点到同一加速卡模板，自动检测节点重叠冲突
          </Typography.Text>
        </div>
        <Button
          type="primary"
          icon={<PlusOutlined />}
          onClick={() => {
            setPreview(null);
            form.resetFields();
            setModalOpen(true);
          }}
        >
          新建节点池
        </Button>
      </div>

      <Card>
        <Table<MockNodePool>
          rowKey={(r) => r.metadata.name}
          loading={poolsQuery.isLoading}
          dataSource={poolsQuery.data ?? []}
          columns={[
            {
              title: '节点池名称',
              render: (_, r) => (
                <Space>
                  <span className="kmock-mono">{r.metadata.name}</span>
                  {r.metadata.labels?.['kmockgpu.io/binding-mode'] === 'per-node' && (
                    <Tag color="geekblue">单节点绑定</Tag>
                  )}
                </Space>
              ),
            },
            {
              title: '引用 Profile',
              render: (_, r) => <span className="kmock-mono">{r.spec.profileRef}</span>,
            },
            {
              title: '节点选择器',
              render: (_, r) => (
                <Space wrap size={4}>
                  {Object.entries(r.spec.nodeSelector ?? {}).map(([k, v]) => (
                    <Tag key={k} className="kmock-mono">
                      {k}={v}
                    </Tag>
                  ))}
                </Space>
              ),
            },
            {
              title: '状态 / 命中节点',
              render: (_, r) => (
                <Space>
                  {r.spec.paused ? (
                    <Tag color="warning">已暂停</Tag>
                  ) : (
                    <Tag color="success">调和中</Tag>
                  )}
                  <span>匹配 {r.status?.matchedNodes?.length ?? 0} 台</span>
                  {(r.status?.conflictedNodes?.length ?? 0) > 0 && (
                    <Tag color="red">冲突 {r.status?.conflictedNodes?.length} 台</Tag>
                  )}
                </Space>
              ),
            },
            {
              title: '操作',
              width: 180,
              render: (_, r) => (
                <Space>
                  <Switch
                    checked={!r.spec.paused}
                    checkedChildren="启用"
                    unCheckedChildren="暂停"
                    onChange={async (enabled) => {
                      try {
                        await api.updateNodePool(r.metadata.name, {
                          ...r,
                          spec: { ...r.spec, paused: !enabled },
                        });
                        message.success(enabled ? '已恢复调和' : '已暂停调和（保留存量配置）');
                        void queryClient.invalidateQueries({ queryKey: ['node-pools'] });
                      } catch (err) {
                        message.error(err instanceof Error ? err.message : '更新失败');
                      }
                    }}
                  />
                  <Popconfirm
                    title={`删除节点池 ${r.metadata.name}？`}
                    onConfirm={async () => {
                      try {
                        await api.deleteNodePool(r.metadata.name);
                        message.success('已删除');
                        void queryClient.invalidateQueries({ queryKey: ['node-pools'] });
                        void queryClient.invalidateQueries({ queryKey: ['nodes'] });
                      } catch (err) {
                        message.error(err instanceof Error ? err.message : '删除失败');
                      }
                    }}
                  >
                    <Button size="small" danger icon={<DeleteOutlined />} />
                  </Popconfirm>
                </Space>
              ),
            },
          ]}
        />
      </Card>

      <Modal
        title="新建 MockNodePool"
        width={640}
        open={modalOpen}
        onCancel={() => setModalOpen(false)}
        footer={[
          <Button key="preview" onClick={handlePreview}>
            预览匹配节点 & 冲突检查
          </Button>,
          <Button key="cancel" onClick={() => setModalOpen(false)}>
            取消
          </Button>,
          <Button key="ok" type="primary" onClick={handleCreate}>
            创建节点池
          </Button>,
        ]}
      >
        <Space direction="vertical" style={{ width: '100%' }}>
          <Form
            form={form}
            layout="vertical"
            onValuesChange={() => {
              previewSeqRef.current++;
              setPreview(null);
            }}
          >
            <Form.Item name="name" label="节点池名称" rules={[{ required: true }]}>
              <Input placeholder="例如：pool-a100-training" />
            </Form.Item>
            <Form.Item name="profileRef" label="引用 MockAcceleratorProfile" rules={[{ required: true }]}>
              <Select
                placeholder="选择加速卡模板"
                options={(profilesQuery.data ?? []).map((p) => ({
                  value: p.metadata.name,
                  label: p.metadata.name,
                }))}
              />
            </Form.Item>
            <Form.Item
              name="selectorText"
              label="节点标签选择器 (key=value, 多个用逗号分隔)"
              rules={[{ required: true }]}
            >
              <Input placeholder="例如：role=ai-sim, zone=az1" />
            </Form.Item>
          </Form>
          <PreflightPanel result={preview} />
        </Space>
      </Modal>
    </Space>
  );
}
