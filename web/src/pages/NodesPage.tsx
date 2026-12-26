import { useRef, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Alert,
  Button,
  Card,
  Descriptions,
  Divider,
  Drawer,
  Empty,
  Form,
  InputNumber,
  Modal,
  Popconfirm,
  Progress,
  Radio,
  Select,
  Space,
  Table,
  Tag,
  Typography,
  message,
} from 'antd';
import {
  DeleteOutlined,
  ExperimentOutlined,
  EyeOutlined,
  PlusOutlined,
  SettingOutlined,
  SlidersOutlined,
} from '@ant-design/icons';
import { APIError, api, formatBytes } from '../api/client';
import { PreflightPanel } from '../components/PreflightPanel';
import { PhaseTag, VendorTag } from '../components/VendorTag';
import type {
  AllocationStatusSnapshot,
  DeviceStatusSnapshot,
  FaultType,
  GroupBuildRequest,
  NodeDetail,
  PreflightResult,
} from '../types/api';

const FAULT_OPTIONS: Array<{ value: FaultType; label: string }> = [
  { value: 'device_lost', label: 'device_lost（单卡掉卡 / Unhealthy）' },
  { value: 'device_bus_absent', label: 'device_bus_absent（PCI 总线消失）' },
  { value: 'driver_init_fail', label: 'driver_init_fail（PCI 正常但驱动 Init 失败）' },
  { value: 'ecc_double_bit', label: 'ecc_double_bit（双比特不可纠正 ECC / Xid 48）' },
  { value: 'page_retirement', label: 'page_retirement（页退休 / Xid 63）' },
  { value: 'contained_error', label: 'contained_error（遏制错误 / Xid 94）' },
];

export function NodesPage({ allowPodDrain }: { allowPodDrain: boolean }) {
  const queryClient = useQueryClient();
  const [detailNodeName, setDetailNodeName] = useState<string | null>(null);
  const [configNode, setConfigNode] = useState<NodeDetail | null>(null);

  // GPU Config Wizard state
  const [configMode, setConfigMode] = useState<'preset' | 'profileRef'>('preset');
  const [selectedProfileRef, setSelectedProfileRef] = useState<string>('');
  const [groups, setGroups] = useState<GroupBuildRequest[]>([
    { presetID: 'nvidia-a100-80g', count: 4, mode: 'whole-card', fidelity: 'l1' },
  ]);
  const [preflight, setPreflight] = useState<PreflightResult | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const dryRunSeqRef = useRef(0);

  const clearPreflight = () => {
    dryRunSeqRef.current++;
    setPreflight(null);
  };

  // Quick Fault & Override modals
  const [faultTarget, setFaultTarget] = useState<{ node: string; dev: DeviceStatusSnapshot } | null>(null);
  const [faultType, setFaultType] = useState<FaultType>('device_lost');
  const [faultDuration, setFaultDuration] = useState<string>('10m');

  const [overrideTarget, setOverrideTarget] = useState<{ node: string; dev: DeviceStatusSnapshot } | null>(null);
  const [overrideForm] = Form.useForm();

  const nodesQuery = useQuery({
    queryKey: ['nodes'],
    queryFn: api.listNodes,
    refetchInterval: 5000,
  });
  const presetsQuery = useQuery({ queryKey: ['presets'], queryFn: api.listPresets });
  const profilesQuery = useQuery({ queryKey: ['profiles'], queryFn: api.listProfiles });

  const detailNode = nodesQuery.data?.find((n) => n.name === detailNodeName) ?? null;

  const openConfigDrawer = (node: NodeDetail) => {
    setConfigNode(node);
    setPreflight(null);
    setConfigMode('preset');
    setSelectedProfileRef(node.profileName || '');
    setGroups([{ presetID: 'nvidia-a100-80g', count: 4, mode: 'whole-card', fidelity: 'l1' }]);
  };

  const buildPayload = () =>
    configMode === 'profileRef'
      ? { profileRef: selectedProfileRef }
      : { groups };

  const handleDryRun = async () => {
    if (!configNode) return;
    const seq = ++dryRunSeqRef.current;
    setSubmitting(true);
    try {
      const res = await api.dryRunNodeGPUConfig(configNode.name, buildPayload());
      if (dryRunSeqRef.current === seq) {
        setPreflight(res);
      }
    } catch (err) {
      if (dryRunSeqRef.current === seq) {
        message.error(err instanceof Error ? err.message : '预检失败');
      }
    } finally {
      if (dryRunSeqRef.current === seq) {
        setSubmitting(false);
      }
    }
  };

  const handleApplyConfig = async () => {
    if (!configNode) return;
    setSubmitting(true);
    try {
      await api.setNodeGPUConfig(configNode.name, buildPayload());
      message.success(`已向节点 ${configNode.name} 下发 GPU 配置，等待 Agent 收敛`);
      setConfigNode(null);
      setPreflight(null);
      void queryClient.invalidateQueries({ queryKey: ['nodes'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    } catch (err) {
      if (err instanceof APIError && err.details && typeof err.details === 'object') {
        setPreflight(err.details as PreflightResult);
      }
      message.error(err instanceof Error ? err.message : '配置下发失败');
    } finally {
      setSubmitting(false);
    }
  };

  const handleRemoveConfig = async (nodeName: string) => {
    try {
      await api.deleteNodeGPUConfig(nodeName);
      message.success(`已移除节点 ${nodeName} 的独立 GPU 配置，Agent 将回归 Idle 待机`);
      void queryClient.invalidateQueries({ queryKey: ['nodes'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    } catch (err) {
      message.error(err instanceof Error ? err.message : '移除配置失败');
    }
  };

  const handleDrain = async (nodeName: string) => {
    try {
      const res = await api.drainNodeMockPods(nodeName);
      message.success(`已驱逐 ${res.evictedPods.length} 个占用 Mock GPU 的 Pod`);
      void queryClient.invalidateQueries({ queryKey: ['nodes'] });
    } catch (err) {
      message.error(err instanceof Error ? err.message : '排空失败');
    }
  };

  const handleQuickInjectFault = async () => {
    if (!faultTarget) return;
    try {
      const name = `quick-${faultTarget.node}-${faultTarget.dev.slotKey}-${Date.now()}`
        .toLowerCase()
        .replace(/[^a-z0-9-]/g, '-');
      await api.createFaultPolicy({
        apiVersion: 'kmockgpu.io/v1alpha1',
        kind: 'MockFaultPolicy',
        metadata: { name },
        spec: {
          enabled: true,
          nodeNames: [faultTarget.node],
          deviceSelector: {
            vendor: faultTarget.dev.vendor,
            deviceUID: faultTarget.dev.uid,
          },
          faultType,
          duration: faultDuration || undefined,
        },
      });
      message.success(`已创建故障策略 ${name}`);
      setFaultTarget(null);
      void queryClient.invalidateQueries({ queryKey: ['fault-policies'] });
    } catch (err) {
      message.error(err instanceof Error ? err.message : '注入故障失败');
    }
  };

  const handleSaveOverride = async () => {
    if (!overrideTarget) return;
    const vals = await overrideForm.validateFields();
    try {
      await api.upsertDeviceOverride(overrideTarget.node, overrideTarget.dev.uid, {
        temperatureMilliC:
          vals.temperatureC !== undefined && vals.temperatureC !== null
            ? Math.round(vals.temperatureC * 1000)
            : undefined,
        powerUsageMilliWatts:
          vals.powerW !== undefined && vals.powerW !== null
            ? Math.round(vals.powerW * 1000)
            : undefined,
        ttlSeconds: vals.ttlSeconds ?? 300,
      });
      message.success('遥测覆写已下发');
      setOverrideTarget(null);
      void queryClient.invalidateQueries({ queryKey: ['nodes'] });
    } catch (err) {
      message.error(err instanceof Error ? err.message : '设置覆写失败');
    }
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <div>
        <Typography.Title level={4} style={{ margin: 0 }}>
          节点 GPU 管理
        </Typography.Title>
        <Typography.Text type="secondary">
          为集群中任意节点动态配置厂商、卡型、卡数、切分模式（整卡 / HAMi / DRA），并实时查看逐卡占用与故障状态
        </Typography.Text>
      </div>

      <Card>
        <Table<NodeDetail>
          rowKey="name"
          loading={nodesQuery.isLoading}
          dataSource={nodesQuery.data ?? []}
          pagination={{ pageSize: 20 }}
          columns={[
            {
              title: '节点名称',
              dataIndex: 'name',
              render: (name: string, rec) => (
                <Space direction="vertical" size={0}>
                  <Typography.Link strong onClick={() => setDetailNodeName(name)}>
                    {name}
                  </Typography.Link>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    {rec.kubeletVersion || 'K8s Node'}
                  </Typography.Text>
                </Space>
              ),
            },
            {
              title: 'Agent 状态',
              dataIndex: 'phase',
              render: (phase, rec) => (
                <Space direction="vertical" size={2}>
                  <PhaseTag phase={phase} />
                  {rec.conflictedPools && rec.conflictedPools.length > 0 && (
                    <Tag color="red">Pool 冲突: {rec.conflictedPools.join(', ')}</Tag>
                  )}
                </Space>
              ),
            },
            {
              title: '节点能力',
              render: (_, rec) => {
                const cap = rec.status?.capabilities;
                if (!cap) return <Tag>未上报</Tag>;
                return (
                  <Space size={4} wrap>
                    {cap.l1Supported && <Tag color="blue">L1</Tag>}
                    {cap.draEnabled && <Tag color="cyan">DRA</Tag>}
                    {cap.l2Supported ? (
                      <Tag color="green">L2 (NRI)</Tag>
                    ) : (
                      <Tag color="default">无 NRI</Tag>
                    )}
                  </Space>
                );
              },
            },
            {
              title: '当前模拟卡配置',
              render: (_, rec) => {
                const gs = rec.status?.groups;
                if (!gs || gs.length === 0) {
                  return <Typography.Text type="secondary">未配置 (0 GPU)</Typography.Text>;
                }
                return (
                  <Space direction="vertical" size={2}>
                    {gs.map((g) => (
                      <Space key={g.name} size={4}>
                        <VendorTag vendor={g.vendor} />
                        <span>
                          {g.count}× {g.model}
                        </span>
                        <Tag>{(g.fidelity ?? 'l1').toUpperCase()}</Tag>
                        {g.hamiEnabled && <Tag color="orange">HAMi</Tag>}
                        {g.draEnabled && <Tag color="cyan">DRA</Tag>}
                      </Space>
                    ))}
                  </Space>
                );
              },
            },
            {
              title: '绑定方式',
              render: (_, rec) => {
                if (rec.bindingMode === 'per-node') {
                  return <Tag color="geekblue">单节点定制 ({rec.poolName})</Tag>;
                }
                if (rec.bindingMode === 'node-pool') {
                  return <Tag color="purple">节点池: {rec.poolName}</Tag>;
                }
                return <Typography.Text type="secondary">未绑定</Typography.Text>;
              },
            },
            {
              title: '活动分配',
              render: (_, rec) => {
                const cnt = rec.status?.allocations?.length ?? 0;
                return cnt > 0 ? <Tag color="processing">{cnt} 个容器</Tag> : '0';
              },
            },
            {
              title: '操作',
              width: 240,
              render: (_, rec) => (
                <Space size="small">
                  <Button
                    size="small"
                    type="primary"
                    icon={<SettingOutlined />}
                    onClick={() => openConfigDrawer(rec)}
                  >
                    配置 GPU
                  </Button>
                  <Button
                    size="small"
                    icon={<EyeOutlined />}
                    onClick={() => setDetailNodeName(rec.name)}
                  >
                    详情
                  </Button>
                  {rec.bindingMode === 'per-node' && (
                    <Popconfirm
                      title={`移除节点 ${rec.name} 的模拟 GPU 配置？`}
                      description="存在活动 GPU Pod 时将被安全拦截。"
                      onConfirm={() => handleRemoveConfig(rec.name)}
                    >
                      <Button size="small" danger icon={<DeleteOutlined />} />
                    </Popconfirm>
                  )}
                </Space>
              ),
            },
          ]}
        />
      </Card>

      {/* Node Detail Drawer */}
      <Drawer
        title={detailNode ? `节点详情：${detailNode.name}` : '节点详情'}
        width={860}
        open={Boolean(detailNode)}
        onClose={() => setDetailNodeName(null)}
        extra={
          detailNode && (
            <Space>
              {allowPodDrain && (detailNode.status?.allocations?.length ?? 0) > 0 && (
                <Popconfirm
                  title="驱逐该节点上所有占用 Mock GPU 的 Pod？"
                  onConfirm={() => handleDrain(detailNode.name)}
                >
                  <Button danger>排空 GPU Pod</Button>
                </Popconfirm>
              )}
              <Button type="primary" onClick={() => openConfigDrawer(detailNode)}>
                修改 GPU 配置
              </Button>
            </Space>
          )
        }
      >
        {detailNode && (
          <Space direction="vertical" size="middle" style={{ width: '100%' }}>
            {detailNode.status?.phase === 'Blocked' && (
              <Alert
                type="warning"
                showIcon
                message="节点配置变更已暂挂 (Blocked)"
                description={detailNode.status.blockedReason}
              />
            )}
            {detailNode.status?.lastError && (
              <Alert
                type="error"
                showIcon
                message="最近同步错误"
                description={detailNode.status.lastError}
              />
            )}

            <Descriptions bordered size="small" column={2}>
              <Descriptions.Item label="Agent 状态">
                <PhaseTag phase={detailNode.phase} />
              </Descriptions.Item>
              <Descriptions.Item label="当前 Profile">
                <span className="kmock-mono">{detailNode.profileName || '-'}</span>
              </Descriptions.Item>
              <Descriptions.Item label="运行时">
                {detailNode.status?.capabilities.runtimeKind || '-'} (containerd{' '}
                {detailNode.status?.capabilities.containerdVersion || '-'})
              </Descriptions.Item>
              <Descriptions.Item label="Agent Epoch / Rev">
                {detailNode.status?.agentEpoch ?? 0} / {detailNode.status?.revision ?? 0}
              </Descriptions.Item>
              <Descriptions.Item label="L2 能力">
                {detailNode.status?.capabilities.l2Supported
                  ? `支持 (${detailNode.status.capabilities.recommendedL2Mode})`
                  : detailNode.status?.capabilities.l2RejectReason || '不支持'}
              </Descriptions.Item>
              <Descriptions.Item label="已生效 Hash">
                <span className="kmock-mono">
                  {detailNode.status?.appliedProfileHash?.slice(0, 20) || '-'}
                </span>
              </Descriptions.Item>
            </Descriptions>

            <Divider orientation="left">模拟设备明细 ({detailNode.status?.devices?.length ?? 0})</Divider>
            {!detailNode.status?.devices || detailNode.status.devices.length === 0 ? (
              <Empty description="当前节点处于 Idle 态，无模拟设备" />
            ) : (
              <div className="kmock-card-grid">
                {detailNode.status.devices.map((dev) => {
                  const memPct =
                    dev.physicalMemoryBytes > 0
                      ? Math.round((dev.allocatedMemoryBytes / dev.physicalMemoryBytes) * 100)
                      : 0;
                  return (
                    <Card
                      key={dev.uid}
                      size="small"
                      title={
                        <Space size={6}>
                          <VendorTag vendor={dev.vendor} />
                          <span>{dev.slotKey}</span>
                          <Tag color={dev.healthy ? 'success' : 'error'}>
                            {dev.healthy ? 'Healthy' : 'Unhealthy'}
                          </Tag>
                        </Space>
                      }
                      extra={
                        <Space size={4}>
                          <Button
                            size="small"
                            icon={<ExperimentOutlined />}
                            onClick={() => {
                              setFaultTarget({ node: detailNode.name, dev });
                              setFaultType('device_lost');
                            }}
                          >
                            故障
                          </Button>
                          <Button
                            size="small"
                            icon={<SlidersOutlined />}
                            onClick={() => {
                              setOverrideTarget({ node: detailNode.name, dev });
                              overrideForm.setFieldsValue({
                                temperatureC: Math.round(dev.temperatureMilliC / 1000),
                                powerW: Math.round(dev.powerUsageMilliWatts / 1000),
                                ttlSeconds: 300,
                              });
                            }}
                          >
                            覆写
                          </Button>
                        </Space>
                      }
                    >
                      <Space direction="vertical" size={4} style={{ width: '100%' }}>
                        <Typography.Text strong>{dev.model}</Typography.Text>
                        <Typography.Text type="secondary" className="kmock-mono">
                          UID: {dev.uid} | BDF: {dev.effectiveBDF || '-'} | NUMA: {dev.numaNode}
                        </Typography.Text>
                        <div>
                          <Typography.Text style={{ fontSize: 12 }}>
                            显存：{formatBytes(dev.allocatedMemoryBytes)} /{' '}
                            {formatBytes(dev.physicalMemoryBytes)}
                          </Typography.Text>
                          <Progress percent={memPct} size="small" />
                        </div>
                        <Space size="middle" style={{ fontSize: 12 }}>
                          <span>温度: {(dev.temperatureMilliC / 1000).toFixed(1)} °C</span>
                          <span>功耗: {(dev.powerUsageMilliWatts / 1000).toFixed(0)} W</span>
                          {dev.hasOverride && <Tag color="gold">已人工覆写</Tag>}
                        </Space>
                        {dev.activeFaults && dev.activeFaults.length > 0 && (
                          <Space wrap size={4}>
                            {dev.activeFaults.map((f) => (
                              <Tag color="red" key={f}>
                                {f}
                              </Tag>
                            ))}
                          </Space>
                        )}
                      </Space>
                    </Card>
                  );
                })}
              </div>
            )}

            <Divider orientation="left">
              容器级活动分配 ({detailNode.status?.allocations?.length ?? 0})
            </Divider>
            <Table<AllocationStatusSnapshot>
              size="small"
              rowKey="setUID"
              pagination={false}
              dataSource={detailNode.status?.allocations ?? []}
              columns={[
                {
                  title: 'Pod / Container',
                  render: (_, a) => `${a.namespace}/${a.podName} (${a.containerName})`,
                },
                { title: '阶段', dataIndex: 'phase', render: (p) => <Tag color="blue">{p}</Tag> },
                {
                  title: '分配明细',
                  render: (_, a) =>
                    a.entries
                      .map(
                        (e) =>
                          `${e.resourceName} -> ${e.deviceUID} (${formatBytes(e.memoryBytes)})`,
                      )
                      .join('; '),
                },
              ]}
            />
          </Space>
        )}
      </Drawer>

      {/* GPU Config Wizard Drawer */}
      <Drawer
        title={configNode ? `配置节点 GPU：${configNode.name}` : '配置节点 GPU'}
        width={680}
        open={Boolean(configNode)}
        onClose={() => setConfigNode(null)}
        extra={
          <Space>
            <Button onClick={handleDryRun} loading={submitting}>
              执行预检 (Dry-Run)
            </Button>
            <Button type="primary" onClick={handleApplyConfig} loading={submitting}>
              确认下发
            </Button>
          </Space>
        }
      >
        <Space direction="vertical" size="middle" style={{ width: '100%' }}>
          <Radio.Group
            value={configMode}
            onChange={(e) => {
              setConfigMode(e.target.value);
              clearPreflight();
            }}
            optionType="button"
            buttonStyle="solid"
          >
            <Radio.Button value="preset">按厂商预设快捷配置</Radio.Button>
            <Radio.Button value="profileRef">引用已有 Profile 模板</Radio.Button>
          </Radio.Group>

          {configMode === 'profileRef' ? (
            <Select
              style={{ width: '100%' }}
              placeholder="选择集群中已有的 MockAcceleratorProfile"
              value={selectedProfileRef || undefined}
              onChange={(v) => {
                setSelectedProfileRef(v);
                clearPreflight();
              }}
              options={(profilesQuery.data ?? []).map((p) => ({
                value: p.metadata.name,
                label: `${p.metadata.name} (${p.spec.acceleratorGroups.map((g) => `${g.count}×${g.model}`).join(' + ')})`,
              }))}
            />
          ) : (
            <Space direction="vertical" style={{ width: '100%' }} size="middle">
              {groups.map((g, idx) => (
                <Card
                  key={idx}
                  size="small"
                  title={`加速卡组 #${idx + 1}`}
                  extra={
                    groups.length > 1 && (
                      <Button
                        size="small"
                        danger
                        onClick={() => {
                          setGroups(groups.filter((_, i) => i !== idx));
                          clearPreflight();
                        }}
                      >
                        移除
                      </Button>
                    )
                  }
                >
                  <Space direction="vertical" style={{ width: '100%' }} size="small">
                    <Select
                      style={{ width: '100%' }}
                      value={g.presetID}
                      onChange={(presetID) => {
                        const next = [...groups];
                        next[idx] = { ...next[idx], presetID };
                        setGroups(next);
                        clearPreflight();
                      }}
                      options={(presetsQuery.data ?? []).map((p) => ({
                        value: p.id,
                        label: `${p.displayName} (${p.memoryGiB} GiB)`,
                      }))}
                    />
                    <Space wrap>
                      <span>卡数：</span>
                      <InputNumber
                        min={1}
                        max={64}
                        value={g.count}
                        onChange={(v) => {
                          const next = [...groups];
                          next[idx] = { ...next[idx], count: Number(v || 1) };
                          setGroups(next);
                          clearPreflight();
                        }}
                      />
                      <span>调度模式：</span>
                      <Select
                        style={{ width: 140 }}
                        value={g.mode}
                        onChange={(mode) => {
                          const next = [...groups];
                          next[idx] = { ...next[idx], mode };
                          setGroups(next);
                          clearPreflight();
                        }}
                        options={[
                          { value: 'whole-card', label: '整卡 (DP L1-A)' },
                          { value: 'hami', label: 'HAMi 算力切分' },
                          { value: 'dra', label: 'K8s DRA' },
                        ]}
                      />
                      <span>保真层：</span>
                      <Select
                        style={{ width: 110 }}
                        value={g.fidelity}
                        onChange={(fidelity) => {
                          const next = [...groups];
                          next[idx] = { ...next[idx], fidelity };
                          setGroups(next);
                          clearPreflight();
                        }}
                        options={[
                          { value: 'l1', label: 'L1 (默认)' },
                          {
                            value: 'l2',
                            label: 'L2 (需 NRI)',
                            disabled: configNode ? !configNode.status?.capabilities.l2Supported : false,
                          },
                        ]}
                      />
                    </Space>
                  </Space>
                </Card>
              ))}
              <Button
                block
                type="dashed"
                icon={<PlusOutlined />}
                onClick={() => {
                  setGroups([
                    ...groups,
                    { presetID: 'ascend-910b4-32g', count: 2, mode: 'whole-card', fidelity: 'l1' },
                  ]);
                  clearPreflight();
                }}
              >
                添加异构加速卡组（支持同节点多厂商混部）
              </Button>
            </Space>
          )}

          <PreflightPanel result={preflight} />
        </Space>
      </Drawer>

      {/* Quick Fault Modal */}
      <Modal
        title={faultTarget ? `注入单卡故障：${faultTarget.node} / ${faultTarget.dev.slotKey}` : '注入故障'}
        open={Boolean(faultTarget)}
        onCancel={() => setFaultTarget(null)}
        onOk={handleQuickInjectFault}
        okText="注入故障"
        okButtonProps={{ danger: true }}
      >
        <Space direction="vertical" style={{ width: '100%' }}>
          <Typography.Text type="secondary" className="kmock-mono">
            DeviceUID: {faultTarget?.dev.uid}
          </Typography.Text>
          <Select
            style={{ width: '100%' }}
            value={faultType}
            onChange={setFaultType}
            options={FAULT_OPTIONS}
          />
          <Select
            style={{ width: '100%' }}
            value={faultDuration}
            onChange={setFaultDuration}
            options={[
              { value: '2m', label: '持续 2 分钟后自动恢复' },
              { value: '10m', label: '持续 10 分钟后自动恢复' },
              { value: '1h', label: '持续 1 小时后自动恢复' },
              { value: '', label: '永久生效（需手动清除）' },
            ]}
          />
        </Space>
      </Modal>

      {/* Telemetry Override Modal */}
      <Modal
        title={overrideTarget ? `人工遥测覆写：${overrideTarget.dev.slotKey}` : '遥测覆写'}
        open={Boolean(overrideTarget)}
        onCancel={() => setOverrideTarget(null)}
        onOk={handleSaveOverride}
        footer={[
          overrideTarget?.dev.hasOverride && (
            <Button
              key="clear"
              danger
              onClick={async () => {
                if (!overrideTarget) return;
                try {
                  await api.deleteDeviceOverride(overrideTarget.node, overrideTarget.dev.uid);
                  message.success('已清除人工覆写');
                  setOverrideTarget(null);
                  void queryClient.invalidateQueries({ queryKey: ['nodes'] });
                } catch (err) {
                  message.error(err instanceof Error ? err.message : '清除覆写失败');
                }
              }}
            >
              清除覆写
            </Button>
          ),
          <Button key="cancel" onClick={() => setOverrideTarget(null)}>
            取消
          </Button>,
          <Button key="ok" type="primary" onClick={handleSaveOverride}>
            应用覆写
          </Button>,
        ]}
      >
        <Form form={overrideForm} layout="vertical">
          <Form.Item name="temperatureC" label="模拟温度 (°C)">
            <InputNumber min={0} max={130} style={{ width: '100%' }} />
          </Form.Item>
          <Form.Item name="powerW" label="模拟功耗 (W)">
            <InputNumber min={0} max={1200} style={{ width: '100%' }} />
          </Form.Item>
          <Form.Item name="ttlSeconds" label="有效期 TTL (秒，0 为不过期)">
            <InputNumber min={0} max={86400} style={{ width: '100%' }} />
          </Form.Item>
        </Form>
      </Modal>
    </Space>
  );
}
