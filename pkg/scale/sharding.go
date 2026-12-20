package scale

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
)

// DeploymentMode enumerates the kmockgpu data-plane operating modes evaluated for large-scale clusters.
type DeploymentMode string

const (
	ModeDaemonSetL1A     DeploymentMode = "daemonset-l1a"
	ModeDaemonSetL1BHAMi DeploymentMode = "daemonset-l1b-hami"
	ModeDaemonSetDRA     DeploymentMode = "daemonset-dra"
	ModeKWOKSharded      DeploymentMode = "kwok-sharded"

	MaxSupportedNodes  = 100_000
	MaxDevicesPerNode  = 1024
	MaxSupportedShards = 10_000
)

// ScaleInput describes a target simulation cluster size for API Server, etcd, memory, and metric cardinality sizing.
type ScaleInput struct {
	Mode                  DeploymentMode `json:"mode"`
	NodeCount             int            `json:"nodeCount"`
	DevicesPerNode        int            `json:"devicesPerNode"`
	PodsPerNode           int            `json:"podsPerNode"`
	MetricsPerDevice      int            `json:"metricsPerDevice"` // default 6 (DCGM/NPU/MX/XPU baseline)
	SyncIntervalSeconds   float64        `json:"syncIntervalSeconds"`
	ShardCount            int            `json:"shardCount"` // for KWOK sharded mode (default auto target ~250 avg/shard)
	DisablePerCardMetrics bool           `json:"disablePerCardMetrics"`
}

// CostEstimate reports assumption-driven quantitative resource and control-plane budgets for a target scale scenario.
type CostEstimate struct {
	Mode                  DeploymentMode `json:"mode"`
	NodeCount             int            `json:"nodeCount"`
	TotalDevices          int64          `json:"totalDevices"`
	RecommendedShards     int            `json:"recommendedShards"`
	EstimatedMetricSeries int64          `json:"estimatedMetricSeries"`
	EstimatedEtcdObjects  int64          `json:"estimatedEtcdObjects"`
	EstimatedEtcdBytes    int64          `json:"estimatedEtcdBytes"`
	SteadyStateWriteQPS   float64        `json:"steadyStateWriteQPS"`
	TotalAgentRAMMiB      int64          `json:"totalAgentRAMMiB"`
	PerShardRAMMiB        int64          `json:"perShardRAMMiB"`
	Recommendation        string         `json:"recommendation"`
	Warnings              []string       `json:"warnings,omitempty"`
}

// EstimateScale computes assumption-driven API Server QPS, etcd footprint, RAM, and Prometheus series cardinality
// using checked int64 arithmetic and exact per-slice header + per-device payload accounting (Codex P2-10).
func EstimateScale(in ScaleInput) (CostEstimate, error) {
	if in.NodeCount <= 0 || in.NodeCount > MaxSupportedNodes {
		return CostEstimate{}, fmt.Errorf("nodeCount must be in [1, %d], got %d", MaxSupportedNodes, in.NodeCount)
	}
	if in.DevicesPerNode <= 0 || in.DevicesPerNode > MaxDevicesPerNode {
		return CostEstimate{}, fmt.Errorf("devicesPerNode must be in [1, %d], got %d", MaxDevicesPerNode, in.DevicesPerNode)
	}
	if in.PodsPerNode < 0 {
		return CostEstimate{}, fmt.Errorf("podsPerNode must be >= 0, got %d", in.PodsPerNode)
	}
	if in.ShardCount < 0 || in.ShardCount > MaxSupportedShards {
		return CostEstimate{}, fmt.Errorf("shardCount must be in [0, %d], got %d", MaxSupportedShards, in.ShardCount)
	}
	if in.MetricsPerDevice < 0 {
		return CostEstimate{}, fmt.Errorf("metricsPerDevice must be >= 0, got %d", in.MetricsPerDevice)
	}
	if in.MetricsPerDevice == 0 {
		in.MetricsPerDevice = 6
	}
	if math.IsNaN(in.SyncIntervalSeconds) || math.IsInf(in.SyncIntervalSeconds, 0) || in.SyncIntervalSeconds < 0 {
		return CostEstimate{}, fmt.Errorf("syncIntervalSeconds must be finite and >= 0, got %v", in.SyncIntervalSeconds)
	}
	if in.SyncIntervalSeconds == 0 {
		in.SyncIntervalSeconds = 30
	}
	if in.Mode == "" {
		in.Mode = ModeDaemonSetL1A
	}

	nodes := int64(in.NodeCount)
	devsPerNode := int64(in.DevicesPerNode)
	podsPerNode := int64(in.PodsPerNode)
	totalDevices := nodes * devsPerNode

	est := CostEstimate{
		Mode:         in.Mode,
		NodeCount:    in.NodeCount,
		TotalDevices: totalDevices,
	}

	if in.DisablePerCardMetrics {
		est.EstimatedMetricSeries = nodes * 6
	} else {
		est.EstimatedMetricSeries = totalDevices*int64(in.MetricsPerDevice) + nodes*2
	}

	slicesPerNode := (devsPerNode + 127) / 128
	if slicesPerNode < 1 {
		slicesPerNode = 1
	}

	switch in.Mode {
	case ModeDaemonSetL1A:
		est.RecommendedShards = in.NodeCount
		est.EstimatedEtcdObjects = nodes * 2
		est.EstimatedEtcdBytes = nodes * (4096 + devsPerNode*320)
		est.SteadyStateWriteQPS = float64(nodes) / (in.SyncIntervalSeconds * 5.0)
		est.PerShardRAMMiB = 38
		est.TotalAgentRAMMiB = nodes * est.PerShardRAMMiB

	case ModeDaemonSetL1BHAMi:
		est.RecommendedShards = in.NodeCount
		est.EstimatedEtcdObjects = nodes*2 + nodes*podsPerNode
		est.EstimatedEtcdBytes = nodes*(8192+devsPerNode*512) + nodes*podsPerNode*2048
		est.SteadyStateWriteQPS = float64(nodes)/in.SyncIntervalSeconds + float64(nodes*podsPerNode)/300.0
		est.PerShardRAMMiB = 56
		est.TotalAgentRAMMiB = nodes * est.PerShardRAMMiB

	case ModeDaemonSetDRA:
		est.RecommendedShards = in.NodeCount
		est.EstimatedEtcdObjects = nodes*(1+slicesPerNode) + nodes*podsPerNode
		// P2-10: Separate slice header overhead (2048 B/slice) from per-device payload (1200 B/device) —
		// NEVER multiply total devices per node by slicesPerNode!
		perNodeSliceBytes := slicesPerNode*2048 + devsPerNode*1200
		est.EstimatedEtcdBytes = nodes*perNodeSliceBytes + nodes*podsPerNode*2048
		est.SteadyStateWriteQPS = float64(nodes)/(in.SyncIntervalSeconds*5.0) + float64(nodes*podsPerNode)/300.0
		est.PerShardRAMMiB = 48
		est.TotalAgentRAMMiB = nodes * est.PerShardRAMMiB

	case ModeKWOKSharded:
		shards := in.ShardCount
		if shards == 0 {
			shards = (in.NodeCount + 249) / 250
			if shards < 1 {
				shards = 1
			}
		}
		est.RecommendedShards = shards
		est.EstimatedEtcdObjects = nodes*(1+slicesPerNode) + int64(shards)*2
		perNodeBytes := 2048 + slicesPerNode*1024 + devsPerNode*900
		est.EstimatedEtcdBytes = nodes * perNodeBytes
		est.SteadyStateWriteQPS = float64(shards)/10.0 + float64(nodes)/(in.SyncIntervalSeconds*10.0)
		avgNodesPerShard := (nodes + int64(shards) - 1) / int64(shards)
		est.PerShardRAMMiB = 45 + (avgNodesPerShard*devsPerNode)/16
		est.TotalAgentRAMMiB = int64(shards) * est.PerShardRAMMiB

	default:
		return CostEstimate{}, fmt.Errorf("unsupported deployment mode %q", in.Mode)
	}

	if est.EstimatedMetricSeries > 100_000 {
		est.Warnings = append(est.Warnings, fmt.Sprintf("high Prometheus cardinality (%d series): enable disablePerCardMetrics or scrape relabeling", est.EstimatedMetricSeries))
	}
	if est.SteadyStateWriteQPS > 100 {
		est.Warnings = append(est.Warnings, fmt.Sprintf("high API Server write QPS (%.1f/s): increase syncIntervalSeconds or shard via KWOK", est.SteadyStateWriteQPS))
	}
	if est.TotalAgentRAMMiB > 32_768 {
		est.Warnings = append(est.Warnings, fmt.Sprintf("high aggregate DaemonSet memory (%d MiB): prefer kwok-sharded mode for control-plane scale testing", est.TotalAgentRAMMiB))
	}

	switch {
	case in.NodeCount <= 100:
		est.Recommendation = "DAEMONSET_RECOMMENDED: standard per-node DaemonSet (L1/L2/DRA) provides full kubelet & runtime fidelity well within API Server budgets."
	case in.NodeCount <= 500 && in.Mode != ModeDaemonSetL1BHAMi:
		est.Recommendation = "HYBRID_ACCEPTABLE: DaemonSet or DRA remains viable; monitor Prometheus series cardinality and etcd ResourceSlice churn."
	default:
		est.Recommendation = "KWOK_SHARDED_RECOMMENDED: adopt sharded KWOK virtual-node data plane (target ~250 avg nodes/shard) with node-aggregated metrics to cap RAM, QPS, and etcd cost."
	}

	return est, nil
}

// --- Rendezvous (HRW) Sharding Planner for KWOK Virtual Nodes ---

// AssignShard returns the deterministic shard index [0, shardCount) owning nodeName
// via Highest Random Weight (Rendezvous) hashing for a fixed shard membership.
// Note: Distributed fencing during membership transitions requires Lease/epoch coordination.
func AssignShard(nodeName string, shardCount int) (int, error) {
	if nodeName == "" {
		return -1, errors.New("nodeName must not be empty")
	}
	if shardCount <= 0 {
		return -1, errors.New("shardCount must be > 0")
	}
	bestShard := 0
	var bestWeight uint64
	for s := range shardCount {
		w := hrwScore(nodeName, s)
		if s == 0 || w > bestWeight {
			bestWeight = w
			bestShard = s
		}
	}
	return bestShard, nil
}

// OwnsNode returns true iff shardIndex owns nodeName out of shardCount shards.
func OwnsNode(nodeName string, shardIndex, shardCount int) bool {
	if shardIndex < 0 || shardIndex >= shardCount {
		return false
	}
	owner, err := AssignShard(nodeName, shardCount)
	return err == nil && owner == shardIndex
}

// PlanShards partitions nodes deterministically across shardCount shards (sorted per shard).
func PlanShards(nodes []string, shardCount int) (map[int][]string, error) {
	if shardCount <= 0 {
		return nil, errors.New("shardCount must be > 0")
	}
	plan := make(map[int][]string, shardCount)
	for s := range shardCount {
		plan[s] = nil
	}
	seen := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		if seen[n] {
			continue
		}
		seen[n] = true
		owner, err := AssignShard(n, shardCount)
		if err != nil {
			return nil, err
		}
		plan[owner] = append(plan[owner], n)
	}
	for s := range plan {
		sort.Strings(plan[s])
	}
	return plan, nil
}

func hrwScore(nodeName string, shard int) uint64 {
	sum := sha256.Sum256([]byte(fmt.Sprintf("kmockgpu-kwok-shard|%d|%s", shard, nodeName)))
	return binary.BigEndian.Uint64(sum[:8])
}
