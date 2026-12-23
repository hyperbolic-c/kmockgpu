import { useNavigate } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { Alert, Button, Card, Col, Empty, Progress, Row, Space, Statistic, Typography } from 'antd';
import {
  AlertOutlined,
  CheckCircleOutlined,
  ClusterOutlined,
  HddOutlined,
  ThunderboltOutlined,
} from '@ant-design/icons';
import { api } from '../api/client';
import { VendorTag } from '../components/VendorTag';
import type { VendorID } from '../types/api';

const VENDORS: VendorID[] = ['nvidia', 'ascend', 'metax', 'kunlunxin'];

export function OverviewPage() {
  const navigate = useNavigate();
  const overviewQuery = useQuery({
    queryKey: ['overview'],
    queryFn: api.getOverview,
    refetchInterval: 10000,
  });

  const ov = overviewQuery.data;

  return (
    <Space direction="vertical" size="large" style={{ width: '100%' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <div>
          <Typography.Title level={4} style={{ margin: 0 }}>
            集群异构 GPU/NPU 模拟总览
          </Typography.Title>
          <Typography.Text type="secondary">
            统一观测所有节点的模拟算力分布、健康度、分配占用与活跃故障
          </Typography.Text>
        </div>
        <Space>
          <Button type="primary" onClick={() => navigate('/nodes')}>
            配置节点 GPU
          </Button>
          <Button onClick={() => navigate('/fault-lab')}>故障演练中心</Button>
        </Space>
      </div>

      {(ov?.blockedNodes ?? 0) > 0 && (
        <Alert
          type="warning"
          showIcon
          message={`当前有 ${ov?.blockedNodes} 台节点处于 Blocked 状态`}
          description="这些节点存在尚未排空的活动 GPU Pod，配置变更或卸载已自动暂挂以保护存量容器；请在「节点 GPU 管理」查看占用明细。"
          action={
            <Button size="small" onClick={() => navigate('/nodes')}>
              查看节点
            </Button>
          }
        />
      )}

      {(ov?.activeFaults ?? 0) > 0 && (
        <Alert
          type="error"
          showIcon
          message={`集群内存在 ${ov?.activeFaults} 个活跃故障`}
          action={
            <Button size="small" danger onClick={() => navigate('/fault-lab')}>
              管理故障
            </Button>
          }
        />
      )}

      <Row gutter={[16, 16]}>
        <Col xs={24} sm={12} lg={6}>
          <Card loading={overviewQuery.isLoading}>
            <Statistic
              title="活跃模拟节点 / 总节点"
              value={ov?.activeMockNodes ?? 0}
              suffix={`/ ${ov?.totalNodes ?? 0}`}
              prefix={<HddOutlined style={{ color: '#1677ff' }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              待机 Idle: {ov?.idleNodes ?? 0} · 离线: {ov?.offlineNodes ?? 0} · 异常:{' '}
              {ov?.errorNodes ?? 0}
            </Typography.Text>
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card loading={overviewQuery.isLoading}>
            <Statistic
              title="健康加速卡 / 总模拟卡"
              value={ov?.healthyDevices ?? 0}
              suffix={`/ ${ov?.totalDevices ?? 0}`}
              prefix={<CheckCircleOutlined style={{ color: '#52c41a' }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              已分配卡数: {ov?.allocatedDevices ?? 0} · 活动分配集: {ov?.activeAllocations ?? 0}
            </Typography.Text>
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card loading={overviewQuery.isLoading}>
            <Statistic
              title="模板 / 节点池"
              value={ov?.profileCount ?? 0}
              suffix={`/ ${ov?.nodePoolCount ?? 0}`}
              prefix={<ClusterOutlined style={{ color: '#722ed1' }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              声明式 CRD 统一管理全集群拓扑
            </Typography.Text>
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card loading={overviewQuery.isLoading}>
            <Statistic
              title="活跃故障 / 故障策略"
              value={ov?.activeFaults ?? 0}
              suffix={`/ ${ov?.faultPolicyCount ?? 0}`}
              prefix={<AlertOutlined style={{ color: (ov?.activeFaults ?? 0) > 0 ? '#ff4d4f' : '#8c8c8c' }} />}
            />
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              默认 simulated 内核日志，零污染宿主机
            </Typography.Text>
          </Card>
        </Col>
      </Row>

      <Card
        title={
          <Space>
            <ThunderboltOutlined />
            <span>四大厂商模拟算力分布</span>
          </Space>
        }
        loading={overviewQuery.isLoading}
      >
        {!ov || ov.totalDevices === 0 ? (
          <Empty
            description="集群暂未分配任何模拟 GPU/NPU，点击右上角「配置节点 GPU」开始"
          />
        ) : (
          <Row gutter={[16, 16]}>
            {VENDORS.map((vendor) => {
              const vs = ov.byVendor?.[vendor] ?? { total: 0, healthy: 0, allocated: 0 };
              const healthPct = vs.total > 0 ? Math.round((vs.healthy / vs.total) * 100) : 0;
              const allocPct = vs.total > 0 ? Math.round((vs.allocated / vs.total) * 100) : 0;
              return (
                <Col xs={24} md={12} key={vendor}>
                  <Card size="small" style={{ background: '#fafafa' }}>
                    <Space direction="vertical" style={{ width: '100%' }} size="small">
                      <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                        <VendorTag vendor={vendor} />
                        <Typography.Text strong>
                          {vs.total} 张（健康 {vs.healthy} · 已分配 {vs.allocated}）
                        </Typography.Text>
                      </div>
                      <div>
                        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                          健康比例
                        </Typography.Text>
                        <Progress percent={healthPct} size="small" status={healthPct < 100 && vs.total > 0 ? 'exception' : 'success'} />
                      </div>
                      <div>
                        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                          已分配比例
                        </Typography.Text>
                        <Progress percent={allocPct} size="small" />
                      </div>
                    </Space>
                  </Card>
                </Col>
              );
            })}
          </Row>
        )}
      </Card>
    </Space>
  );
}
