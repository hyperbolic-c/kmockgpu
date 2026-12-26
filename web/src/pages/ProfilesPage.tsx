import { useRef, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import yaml from 'js-yaml';
import {
  Alert,
  Button,
  Card,
  Input,
  Modal,
  Popconfirm,
  Space,
  Table,
  Tabs,
  Tag,
  Typography,
  message,
} from 'antd';
import { CheckOutlined, DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { api, formatBytes } from '../api/client';
import { VendorTag } from '../components/VendorTag';
import type { MockAcceleratorProfile, Preset, ProfileValidationResult } from '../types/api';

const SAMPLE_PROFILE_YAML = `apiVersion: kmockgpu.io/v1alpha1
kind: MockAcceleratorProfile
metadata:
  name: custom-nvidia-4x80g
spec:
  kernelLog:
    mode: simulated
    hostWriteAuthorized: false
  acceleratorGroups:
    - name: nvidia-a100-pool
      vendor: nvidia
      fidelity: l1
      model: NVIDIA-A100-SXM4-80GB
      driverVersion: "550.90.07"
      count: 4
      ownershipPlan:
        resources:
          - resourceName: nvidia.com/gpu
            publisher: kmockgpu
            allocationEngine: device-plugin
        metricsPublisher: kmockgpu
        hardwareSurfaces: disabled
      resources:
        physical:
          memoryBytes: 85899345920
          powerLimitMilliWatts: 400000
`;

export function ProfilesPage() {
  const queryClient = useQueryClient();
  const [editorOpen, setEditorOpen] = useState(false);
  const [editingName, setEditingName] = useState<string | null>(null);
  const [yamlText, setYamlText] = useState(SAMPLE_PROFILE_YAML);
  const [validation, setValidation] = useState<ProfileValidationResult | null>(null);
  const [saving, setSaving] = useState(false);
  const validateSeqRef = useRef(0);

  const profilesQuery = useQuery({ queryKey: ['profiles'], queryFn: api.listProfiles });
  const presetsQuery = useQuery({ queryKey: ['presets'], queryFn: api.listPresets });

  const handleValidate = async () => {
    const seq = ++validateSeqRef.current;
    try {
      const res = await api.validateProfile({ yaml: yamlText });
      if (validateSeqRef.current === seq) {
        setValidation(res);
      }
    } catch (err) {
      if (validateSeqRef.current === seq) {
        message.error(err instanceof Error ? err.message : '校验请求失败');
      }
    }
  };

  const handleSave = async () => {
    setSaving(true);
    try {
      const parsed = yaml.load(yamlText) as MockAcceleratorProfile;
      if (!parsed || typeof parsed !== 'object' || !parsed.metadata?.name) {
        message.error('YAML 缺少有效的 metadata.name');
        return;
      }
      if (editingName) {
        await api.updateProfile(editingName, parsed);
        message.success(`已更新 Profile ${editingName}`);
      } else {
        await api.createProfile(parsed);
        message.success(`已创建 Profile ${parsed.metadata.name}`);
      }
      setEditorOpen(false);
      setValidation(null);
      void queryClient.invalidateQueries({ queryKey: ['profiles'] });
    } catch (err) {
      message.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setSaving(false);
    }
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <div>
          <Typography.Title level={4} style={{ margin: 0 }}>
            加速卡模板库 (MockAcceleratorProfile)
          </Typography.Title>
          <Typography.Text type="secondary">
            管理可复用的多厂商异构硬件模板，支持在线严格校验与 4 MiB ListAndWatch 预算评估
          </Typography.Text>
        </div>
        <Button
          type="primary"
          icon={<PlusOutlined />}
          onClick={() => {
            setEditingName(null);
            setYamlText(SAMPLE_PROFILE_YAML);
            setValidation(null);
            setEditorOpen(true);
          }}
        >
          新建 Profile (YAML)
        </Button>
      </div>

      <Card>
        <Tabs
          items={[
            {
              key: 'cluster',
              label: `集群模板 (${profilesQuery.data?.length ?? 0})`,
              children: (
                <Table<MockAcceleratorProfile>
                  rowKey={(r) => r.metadata.name}
                  loading={profilesQuery.isLoading}
                  dataSource={profilesQuery.data ?? []}
                  columns={[
                    {
                      title: '模板名称',
                      render: (_, r) => <span className="kmock-mono">{r.metadata.name}</span>,
                    },
                    {
                      title: '加速卡组',
                      render: (_, r) => (
                        <Space wrap>
                          {r.spec.acceleratorGroups.map((g) => (
                            <Space key={g.name} size={4}>
                              <VendorTag vendor={g.vendor} />
                              <span>
                                {g.count}× {g.model} ({(g.fidelity ?? 'l1').toUpperCase()})
                              </span>
                            </Space>
                          ))}
                        </Space>
                      ),
                    },
                    {
                      title: '管理来源',
                      render: (_, r) => {
                        const mgr = r.metadata.labels?.['kmockgpu.io/managed-by'];
                        return mgr === 'kmockgpu-console' ? (
                          <Tag color="blue">Console 管理</Tag>
                        ) : (
                          <Tag>外部 / kubectl</Tag>
                        );
                      },
                    },
                    {
                      title: '操作',
                      width: 180,
                      render: (_, r) => (
                        <Space>
                          <Button
                            size="small"
                            onClick={() => {
                              setEditingName(r.metadata.name);
                              setYamlText(yaml.dump(r, { noRefs: true }));
                              setValidation(null);
                              setEditorOpen(true);
                            }}
                          >
                            编辑 YAML
                          </Button>
                          <Popconfirm
                            title={`删除 Profile ${r.metadata.name}？`}
                            description="若仍被 MockNodePool 引用将被拒绝删除。"
                            onConfirm={async () => {
                              try {
                                await api.deleteProfile(r.metadata.name);
                                message.success('已删除');
                                void queryClient.invalidateQueries({ queryKey: ['profiles'] });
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
              ),
            },
            {
              key: 'presets',
              label: `内置 4 厂商预设目录 (${presetsQuery.data?.length ?? 0})`,
              children: (
                <Table<Preset>
                  rowKey="id"
                  loading={presetsQuery.isLoading}
                  dataSource={presetsQuery.data ?? []}
                  pagination={false}
                  columns={[
                    { title: '厂商', dataIndex: 'vendor', render: (v) => <VendorTag vendor={v} /> },
                    { title: '型号', dataIndex: 'displayName' },
                    { title: '显存', dataIndex: 'memoryGiB', render: (g) => `${g} GiB` },
                    { title: '默认资源名', dataIndex: 'wholeCardResource', render: (s) => <span className="kmock-mono">{s}</span> },
                    {
                      title: 'L2 支持',
                      render: (_, p) =>
                        p.l2Supported ? (
                          <Tag color="success">支持</Tag>
                        ) : (
                          <Tag color="default">Schema 门禁 (Grade D)</Tag>
                        ),
                    },
                  ]}
                />
              ),
            },
          ]}
        />
      </Card>

      <Modal
        title={editingName ? `编辑 Profile: ${editingName}` : '新建 MockAcceleratorProfile'}
        width={760}
        open={editorOpen}
        onCancel={() => setEditorOpen(false)}
        footer={[
          <Button key="validate" icon={<CheckOutlined />} onClick={handleValidate}>
            严格校验 & 预算评估
          </Button>,
          <Button key="cancel" onClick={() => setEditorOpen(false)}>
            取消
          </Button>,
          <Button key="save" type="primary" loading={saving} onClick={handleSave}>
            保存
          </Button>,
        ]}
      >
        <Space direction="vertical" style={{ width: '100%' }}>
          <Input.TextArea
            rows={18}
            className="kmock-mono"
            value={yamlText}
            onChange={(e) => {
              setYamlText(e.target.value);
              validateSeqRef.current++;
              setValidation(null);
            }}
          />
          {validation && (
            <Alert
              type={validation.valid ? 'success' : 'error'}
              showIcon
              message={
                validation.valid
                  ? `校验通过（最坏态 Proto 预算：${formatBytes(validation.worstCaseProtoBytes)} / ${formatBytes(validation.budgetLimitBytes)}）`
                  : '校验失败'
              }
              description={validation.errors?.join('\n')}
            />
          )}
        </Space>
      </Modal>
    </Space>
  );
}
