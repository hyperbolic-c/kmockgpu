import { useCallback, useEffect, useState } from 'react';
import { Navigate, Route, Routes, useLocation, useNavigate } from 'react-router-dom';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Alert,
  Badge,
  Button,
  Card,
  Input,
  Layout,
  Menu,
  Space,
  Spin,
  Tag,
  Typography,
  message,
} from 'antd';
import {
  AppstoreOutlined,
  ClusterOutlined,
  DashboardOutlined,
  ExperimentOutlined,
  HddOutlined,
  LockOutlined,
  LogoutOutlined,
  ReloadOutlined,
} from '@ant-design/icons';
import {
  api,
  isMockPreviewDefaultBuild,
  isMockPreviewEnabled,
  resetMockPreviewData,
  setDevMockPreviewEnabled,
  setUnauthorizedHandler,
  toggleMockPreviewAuthMode,
  useEventStream,
} from './api/client';
import { OverviewPage } from './pages/OverviewPage';
import { NodesPage } from './pages/NodesPage';
import { ProfilesPage } from './pages/ProfilesPage';
import { NodePoolsPage } from './pages/NodePoolsPage';
import { FaultLabPage } from './pages/FaultLabPage';

const { Header, Sider, Content } = Layout;

function LoginScreen({
  onSuccess,
  mockMode,
  onSwitchAnonymous,
}: {
  onSuccess: () => void;
  mockMode: boolean;
  onSwitchAnonymous?: () => void;
}) {
  const [token, setToken] = useState(
    __KMOCKGPU_MOCK_CAPABLE__ && mockMode ? 'mock-preview-token' : '',
  );
  const [loading, setLoading] = useState(false);

  const handleSubmit = async () => {
    if (!token.trim()) {
      message.warning('请输入访问口令 (Token)');
      return;
    }
    setLoading(true);
    try {
      await api.login(token.trim());
      message.success('登录成功');
      onSuccess();
    } catch (err) {
      message.error(err instanceof Error ? err.message : '登录失败');
    } finally {
      setLoading(false);
    }
  };

  return (
    <div
      style={{
        height: '100vh',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        background: 'linear-gradient(135deg, #001529 0%, #092b4a 100%)',
      }}
    >
      <Card style={{ width: 420, boxShadow: '0 12px 32px rgba(0,0,0,0.35)' }}>
        <Space direction="vertical" style={{ width: '100%' }} size="large">
          <div>
            <Typography.Title level={3} style={{ margin: 0 }}>
              kmockgpu Console
            </Typography.Title>
            <Typography.Text type="secondary">
              多厂商异构 GPU/NPU 模拟控制平台 — 请输入访问 Token
            </Typography.Text>
          </div>
          <Input.Password
            size="large"
            prefix={<LockOutlined />}
            placeholder="KMOCKGPU_CONSOLE_TOKEN"
            value={token}
            onChange={(e) => setToken(e.target.value)}
            onPressEnter={handleSubmit}
          />
          <Button type="primary" size="large" block loading={loading} onClick={handleSubmit}>
            进入控制台
          </Button>
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
            {__KMOCKGPU_MOCK_CAPABLE__ && mockMode ? (
              <>
                本地 Mock 预览口令：<code className="kmock-mono">mock-preview-token</code>
                {onSwitchAnonymous && (
                  <>
                    {' · '}
                    <Typography.Link onClick={onSwitchAnonymous}>切回匿名预览</Typography.Link>
                  </>
                )}
              </>
            ) : (
              <>
                提示：通过 Helm 部署时，可使用{' '}
                <code className="kmock-mono">kubectl get secret kmockgpu-console-auth</code> 获取口令。
              </>
            )}
          </Typography.Text>
        </Space>
      </Card>
    </div>
  );
}

export default function App() {
  const location = useLocation();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [, setMockRevision] = useState(0);
  const mockMode = isMockPreviewEnabled();

  const uiConfigQuery = useQuery({
    queryKey: ['ui-config', mockMode],
    queryFn: api.getUIConfig,
  });

  const authQuery = useQuery({
    queryKey: ['auth-me', mockMode],
    queryFn: api.getAuthMe,
  });

  useEffect(() => {
    setUnauthorizedHandler(() => {
      queryClient.removeQueries({ predicate: (q) => q.queryKey[0] !== 'ui-config' });
      void authQuery.refetch();
    });
    return () => setUnauthorizedHandler(null);
  }, [queryClient, authQuery]);

  const authenticated = authQuery.data?.authenticated ?? false;

  const handleSSE = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ['overview'] });
    void queryClient.invalidateQueries({ queryKey: ['nodes'] });
    void queryClient.invalidateQueries({ queryKey: ['profiles'] });
    void queryClient.invalidateQueries({ queryKey: ['node-pools'] });
    void queryClient.invalidateQueries({ queryKey: ['fault-policies'] });
  }, [queryClient]);

  const sseConnected = useEventStream(authenticated, handleSSE, mockMode);

  if (uiConfigQuery.isLoading || authQuery.isLoading) {
    return (
      <div style={{ height: '100vh', display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
        <Spin size="large" tip="正在连接 kmockgpu Console..." />
      </div>
    );
  }

  if (uiConfigQuery.isError || authQuery.isError || !uiConfigQuery.data) {
    return (
      <div style={{ padding: 48, maxWidth: 540, margin: '0 auto' }}>
        <Alert
          type="error"
          showIcon
          message="无法连接 kmockgpu Console"
          description="获取控制台配置或鉴权状态失败，请检查服务端健康状态后重试。"
          action={
            <Space>
              <Button
                onClick={() => {
                  void uiConfigQuery.refetch();
                  void authQuery.refetch();
                }}
              >
                重试
              </Button>
              {__KMOCKGPU_MOCK_CAPABLE__ && !mockMode && (
                <Button
                  type="primary"
                  onClick={() => {
                    const enabled = setDevMockPreviewEnabled(true);
                    if (enabled) {
                      queryClient.clear();
                      setMockRevision((v) => v + 1);
                      message.success('已切换至本地 Mock 预览模式');
                    } else {
                      message.error('无法启用本地 Mock 预览模式');
                    }
                  }}
                >
                  进入本地 Mock 预览
                </Button>
              )}
            </Space>
          }
        />
      </div>
    );
  }

  if (!authenticated && uiConfigQuery.data.authMode === 'token') {
    return (
      <LoginScreen
        mockMode={mockMode}
        onSuccess={() => void authQuery.refetch()}
        onSwitchAnonymous={
          mockMode
            ? async () => {
                await toggleMockPreviewAuthMode('none');
                queryClient.clear();
                void uiConfigQuery.refetch();
                void authQuery.refetch();
              }
            : undefined
        }
      />
    );
  }

  const menuItems = [
    { key: '/overview', icon: <DashboardOutlined />, label: '集群总览' },
    { key: '/nodes', icon: <HddOutlined />, label: '节点 GPU 管理' },
    { key: '/profiles', icon: <AppstoreOutlined />, label: '加速卡模板库' },
    { key: '/node-pools', icon: <ClusterOutlined />, label: '节点池管理' },
    { key: '/fault-lab', icon: <ExperimentOutlined />, label: '故障演练中心' },
  ];

  const selectedKey =
    menuItems.find((item) => location.pathname.startsWith(item.key))?.key ?? '/overview';

  const handleLogout = async () => {
    try {
      await api.logout();
    } finally {
      queryClient.clear();
      await uiConfigQuery.refetch();
      await authQuery.refetch();
    }
  };

  return (
    <Layout style={{ minHeight: '100vh' }}>
      <Sider width={232} theme="dark" breakpoint="lg" collapsedWidth={64}>
        <div className="kmock-logo">
          <div className="kmock-logo-badge">K</div>
          <span>kmockgpu</span>
        </div>
        <Menu
          theme="dark"
          mode="inline"
          selectedKeys={[selectedKey]}
          items={menuItems}
          onClick={({ key }) => navigate(key)}
          style={{ marginTop: 8 }}
        />
      </Sider>
      <Layout>
        <Header
          style={{
            background: '#fff',
            padding: '0 24px',
            borderBottom: '1px solid #f0f0f0',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
          }}
        >
          <Space size="middle">
            <Typography.Text strong style={{ fontSize: 15 }}>
              {uiConfigQuery.data?.clusterName || 'Kubernetes Cluster'}
            </Typography.Text>
            <Tag color="blue">{uiConfigQuery.data?.namespace || 'kmockgpu-system'}</Tag>
            <Tag>{uiConfigQuery.data?.version || 'v0.2.0'}</Tag>
            <Badge
              status={sseConnected ? 'processing' : 'default'}
              text={sseConnected ? '实时同步已连接' : '轮询模式'}
            />
          </Space>
          <Space>
            <Button
              icon={<ReloadOutlined />}
              onClick={() => {
                void queryClient.invalidateQueries();
                message.success('已刷新集群状态');
              }}
            >
              刷新
            </Button>
            {uiConfigQuery.data?.authMode === 'token' && (
              <Button icon={<LogoutOutlined />} onClick={handleLogout}>
                退出
              </Button>
            )}
          </Space>
        </Header>

        {__KMOCKGPU_MOCK_CAPABLE__ && mockMode && (
          <Alert
            banner
            type="info"
            message="本地 Mock 预览模式（内存模拟 6 节点 · 4 厂商异构集群，支持全量交互演练，未连接真实 Kubernetes 集群）"
            action={
              <Space size="small">
                <Button
                  size="small"
                  onClick={async () => {
                    await resetMockPreviewData();
                    void queryClient.invalidateQueries();
                    message.success('已重置本地 Mock 集群演示数据');
                  }}
                >
                  重置演示数据
                </Button>
                <Button
                  size="small"
                  onClick={async () => {
                    const nextMode = uiConfigQuery.data?.authMode === 'token' ? 'none' : 'token';
                    await toggleMockPreviewAuthMode(nextMode);
                    queryClient.clear();
                    void uiConfigQuery.refetch();
                    void authQuery.refetch();
                  }}
                >
                  {uiConfigQuery.data?.authMode === 'token' ? '切回匿名预览' : '预览 Token 登录页'}
                </Button>
                {!isMockPreviewDefaultBuild() && (
                  <Button
                    size="small"
                    onClick={() => {
                      setDevMockPreviewEnabled(false);
                      queryClient.clear();
                      setMockRevision((v) => v + 1);
                      message.info('已退出本地 Mock 预览模式');
                    }}
                  >
                    退出 Mock
                  </Button>
                )}
              </Space>
            }
          />
        )}

        {!mockMode && uiConfigQuery.data?.authMode === 'none' && (
          <Alert
            banner
            type="warning"
            message="当前运行在匿名调试模式 (--auth-mode=none)，仅建议用于本地 Kind/port-forward 测试环境。"
          />
        )}

        <Content style={{ padding: 24, overflow: 'auto' }}>
          <Routes>
            <Route path="/" element={<Navigate to="/overview" replace />} />
            <Route path="/overview" element={<OverviewPage />} />
            <Route
              path="/nodes"
              element={<NodesPage allowPodDrain={uiConfigQuery.data?.allowPodDrain ?? false} />}
            />
            <Route path="/profiles" element={<ProfilesPage />} />
            <Route path="/node-pools" element={<NodePoolsPage />} />
            <Route path="/fault-lab" element={<FaultLabPage />} />
            <Route path="*" element={<Navigate to="/overview" replace />} />
          </Routes>
        </Content>
      </Layout>
    </Layout>
  );
}
