import { useState } from 'react';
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
import { DeleteOutlined, ExperimentOutlined } from '@ant-design/icons';
import { api } from '../api/client';
import { VendorTag } from '../components/VendorTag';
import type { FaultType, MockFaultPolicy, VendorID } from '../types/api';

const FAULT_TYPES: Array<{ value: FaultType; label: string }> = [
  { value: 'device_lost', label: 'device_lost (单卡 Unhealthy)' },
  { value: 'device_bus_absent', label: 'device_bus_absent (PCI 总线消失)' },
  { value: 'driver_init_fail', label: 'driver_init_fail (驱动 Init 失败)' },
  { value: 'ecc_double_bit', label: 'ecc_double_bit (双比特 ECC / Xid 48)' },
  { value: 'page_retirement', label: 'page_retirement (页退休 / Xid 63)' },
  { value: 'contained_error', label: 'contained_error (遏制错误 / Xid 94)' },
];

export function FaultLabPage() {
  const queryClient = useQueryClient();
  const [createOpen, setCreateOpen] = useState(false);
  const [form] = Form.useForm();

  const faultsQuery = useQuery({
    queryKey: ['fault-policies'],
    queryFn: api.listFaultPolicies,
    refetchInterval: 5000,
  });
  const nodesQuery = useQuery({ queryKey: ['nodes'], queryFn: api.listNodes });

  const handleCreate = async () => {
    const vals = await form.validateFields();
    try {
      const policy: MockFaultPolicy = {
        apiVersion: 'kmockgpu.io/v1alpha1',
        kind: 'MockFaultPolicy',
        metadata: { name: vals.name.trim() },
        spec: {
          enabled: true,
          nodeNames: vals.nodeNames,
          deviceSelector: {
            vendor: vals.vendor as VendorID | undefined,
            slotKeys: vals.slotKey ? [vals.slotKey.trim()] : undefined,
          },
          faultType: vals.faultType,
          action: 'inject',
          duration: vals.duration || undefined,
        },
      };
      await api.createFaultPolicy(policy);
      message.success(`故障策略 ${policy.metadata.name} 已下发`);
      setCreateOpen(false);
      form.resetFields();
      void queryClient.invalidateQueries({ queryKey: ['fault-policies'] });
    } catch (err) {
      message.error(err instanceof Error ? err.message : '创建故障策略失败');
    }
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <div>
          <Typography.Title level={4} style={{ margin: 0 }}>
            故障演练中心 (MockFaultPolicy)
          </Typography.Title>
          <Typography.Text type="secondary">
            声明式注入与自动恢复多厂商硬件/驱动故障，验证监控告警与自愈链路
          </Typography.Text>
        </div>
        <Button
          type="primary"
          danger
          icon={<ExperimentOutlined />}
          onClick={() => {
            form.resetFields();
            form.setFieldsValue({ faultType: 'device_lost', duration: '10m' });
            setCreateOpen(true);
          }}
        >
          新建故障策略
        </Button>
      </div>

      <Card>
        <Table<MockFaultPolicy>
          rowKey={(r) => r.metadata.name}
          loading={faultsQuery.isLoading}
          dataSource={faultsQuery.data ?? []}
          columns={[
            {
              title: '策略名称',
              render: (_, r) => <span className="kmock-mono">{r.metadata.name}</span>,
            },
            {
              title: '故障类型',
              render: (_, r) => <Tag color="red">{r.spec.faultType}</Tag>,
            },
            {
              title: '目标节点 / 设备',
              render: (_, r) => (
                <Space wrap size={4}>
                  {(r.spec.nodeNames ?? []).map((n) => (
                    <Tag key={n}>{n}</Tag>
                  ))}
                  {r.spec.deviceSelector.vendor && (
                    <VendorTag vendor={r.spec.deviceSelector.vendor} />
                  )}
                  {r.spec.deviceSelector.slotKeys?.map((s) => (
                    <Tag key={s}>{s}</Tag>
                  ))}
                  {r.spec.deviceSelector.deviceUID && (
                    <Tag className="kmock-mono">{r.spec.deviceSelector.deviceUID}</Tag>
                  )}
                </Space>
              ),
            },
            {
              title: '持续时长',
              render: (_, r) => r.spec.duration || '持久',
            },
            {
              title: '执行阶段',
              render: (_, r) => {
                const phase = r.status?.phase || (r.spec.enabled ? 'Pending' : 'Disabled');
                const color =
                  phase === 'Active'
                    ? 'error'
                    : phase === 'Expired' || phase === 'Cleared'
                      ? 'default'
                      : 'processing';
                return (
                  <Space>
                    <Tag color={color}>{phase}</Tag>
                    {(r.status?.appliedFaults?.length ?? 0) > 0 && (
                      <span>({r.status?.appliedFaults?.length} 卡)</span>
                    )}
                  </Space>
                );
              },
            },
            {
              title: '操作',
              width: 170,
              render: (_, r) => (
                <Space>
                  <Switch
                    checked={r.spec.enabled}
                    checkedChildren="生效"
                    unCheckedChildren="停用"
                    onChange={async (enabled) => {
                      try {
                        await api.updateFaultPolicy(r.metadata.name, {
                          ...r,
                          spec: { ...r.spec, enabled },
                        });
                        message.success(enabled ? '已重新激活策略' : '已停用并清除对应故障');
                        void queryClient.invalidateQueries({ queryKey: ['fault-policies'] });
                      } catch (err) {
                        message.error(err instanceof Error ? err.message : '更新策略失败');
                      }
                    }}
                  />
                  <Popconfirm
                    title={`删除故障策略 ${r.metadata.name}？`}
                    description="Controller 将自动清理该策略注入的故障。"
                    onConfirm={async () => {
                      try {
                        await api.deleteFaultPolicy(r.metadata.name);
                        message.success('已删除');
                        void queryClient.invalidateQueries({ queryKey: ['fault-policies'] });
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
        title="新建故障注入策略"
        open={createOpen}
        onCancel={() => setCreateOpen(false)}
        onOk={handleCreate}
        okText="下发故障"
        okButtonProps={{ danger: true }}
      >
        <Form form={form} layout="vertical">
          <Form.Item name="name" label="策略名称" rules={[{ required: true }]}>
            <Input placeholder="例如：drill-worker1-card0-lost" />
          </Form.Item>
          <Form.Item name="nodeNames" label="目标节点" rules={[{ required: true }]}>
            <Select
              mode="multiple"
              placeholder="选择一个或多个节点"
              options={(nodesQuery.data ?? []).map((n) => ({ value: n.name, label: n.name }))}
            />
          </Form.Item>
          <Form.Item name="vendor" label="目标厂商" rules={[{ required: true }]}>
            <Select
              options={[
                { value: 'nvidia', label: 'NVIDIA' },
                { value: 'ascend', label: '华为昇腾' },
                { value: 'metax', label: '沐曦 MetaX' },
                { value: 'kunlunxin', label: '昆仑芯' },
              ]}
            />
          </Form.Item>
          <Form.Item name="slotKey" label="可选卡槽位 (例如 card-0，留空表示该厂商全部卡)">
            <Input placeholder="card-0" />
          </Form.Item>
          <Form.Item name="faultType" label="故障类型" rules={[{ required: true }]}>
            <Select options={FAULT_TYPES} />
          </Form.Item>
          <Form.Item name="duration" label="自动恢复时长 (Go duration，如 5m / 1h，留空则持久)">
            <Input placeholder="10m" />
          </Form.Item>
        </Form>
      </Modal>
    </Space>
  );
}
