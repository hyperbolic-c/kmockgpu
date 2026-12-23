package console

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

// PreflightCheck reports the outcome of one validation gate in the 5-step preflight engine.
type PreflightCheck struct {
	Name    string `json:"name"`
	Passed  bool   `json:"passed"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

// NodeConflict identifies a node matched by multiple active MockNodePools.
type NodeConflict struct {
	NodeName string   `json:"nodeName"`
	Pools    []string `json:"pools"`
}

// PreflightResult is the structured Dry-Run / pre-mutation validation report returned to UI & API callers.
type PreflightResult struct {
	OK                  bool                    `json:"ok"`
	StatusCode          int                     `json:"statusCode"` // 200 | 409 | 422
	Checks              []PreflightCheck        `json:"checks"`
	WorstCaseProtoBytes int                     `json:"worstCaseProtoBytes"`
	BudgetLimitBytes    int                     `json:"budgetLimitBytes"`
	MatchedNodes        []string                `json:"matchedNodes,omitempty"`
	ConflictedNodes     []NodeConflict          `json:"conflictedNodes,omitempty"`
	BlockingPods        []agent.BlockingPodInfo `json:"blockingPods,omitempty"`
	RequiresDrain       bool                    `json:"requiresDrain"`
}

// EstimateProfileWorstCaseProtoBytes calculates the maximum worst-case ListAndWatch protobuf size across all
// resources declared in prof and returns (maxBytes, budgetLimitBytes, error).
func EstimateProfileWorstCaseProtoBytes(prof *v1alpha1.MockNodeProfile) (int, int, error) {
	if prof == nil {
		return 0, l1.DefaultSafeListAndWatchBudget, fmt.Errorf("profile is nil")
	}
	maxBytes := 0
	budgetLimit := l1.DefaultSafeListAndWatchBudget

	for _, g := range prof.Spec.AcceleratorGroups {
		limit := g.Resources.Registration.MaxListAndWatchBytes
		if limit <= 0 {
			limit = l1.DefaultSafeListAndWatchBudget
		}
		if limit < budgetLimit {
			budgetLimit = limit
		}
		includeTopo := g.Resources.Registration.IncludeTopology
		factor := g.Resources.Registration.MemoryFactor
		if factor <= 0 {
			factor = 1
		}
		memBytes := g.Resources.Allocatable.MemoryBytes
		if memBytes == 0 {
			memBytes = g.Resources.Physical.MemoryBytes
		}
		totalMiB := uint64(g.Count) * (memBytes / (1024 * 1024))
		virtualMemUnits := int(math.Ceil(float64(totalMiB) / float64(factor)))

		for _, r := range g.OwnershipPlan.Resources {
			if r.Publisher != ownership.PublisherKmockGPU || r.AllocationEngine == ownership.EngineDRA {
				continue
			}
			unitCount := g.Count
			samplePrefix := "dev-0123456789abcdef-"
			resLower := strings.ToLower(r.ResourceName)
			switch {
			case strings.Contains(resLower, "-memory") || strings.Contains(resLower, "vmemory"):
				unitCount = virtualMemUnits
				samplePrefix = fmt.Sprintf("%s-mem-", g.Name)
			case strings.Contains(resLower, "-core") || strings.Contains(resLower, "vcore"):
				unitCount = g.Count * 100
				samplePrefix = fmt.Sprintf("%s-core-", g.Name)
			case g.HAMi != nil && g.HAMi.Enabled && g.Vendor == model.VendorNVIDIA && resLower == "nvidia.com/gpu":
				maxInst := g.Resources.Sharing.MaxInstances
				if maxInst <= 0 {
					maxInst = 4
				}
				unitCount = g.Count * maxInst
				samplePrefix = "dev-0123456789abcdef-vgpu-"
			}
			ids := make([]string, unitCount)
			for i := range unitCount {
				ids[i] = fmt.Sprintf("%s%d", samplePrefix, i)
			}
			sz := l1.WorstCaseProtoSize(ids, includeTopo)
			if sz > maxBytes {
				maxBytes = sz
			}
			if err := l1.ValidateBudget(sz, limit); err != nil {
				return maxBytes, limit, fmt.Errorf("group %q resource %q (%d units, factor=%d): %w", g.Name, r.ResourceName, unitCount, factor, err)
			}
		}
	}
	return maxBytes, budgetLimit, nil
}

// RunPreflight executes the 5-step preflight validation for a proposed profile + pool set against live cluster state.
func RunPreflight(
	proposedProfile *v1alpha1.MockAcceleratorProfile,
	proposedPool *v1alpha1.MockNodePool,
	allPools []*v1alpha1.MockNodePool,
	nodes []KubeNodeInfo,
	statuses map[string]agent.NodeStatusDoc,
	removingNodeName string,
) PreflightResult {
	res := PreflightResult{
		OK:               true,
		StatusCode:       200,
		BudgetLimitBytes: l1.DefaultSafeListAndWatchBudget,
	}

	// Step 1: Schema validation
	if proposedProfile != nil {
		proposedProfile.ApplyDefaults()
		if err := proposedProfile.Validate(); err != nil {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "schema",
				Passed:  false,
				Code:    "INVALID_PROFILE",
				Message: err.Error(),
			})
			return res
		}
	}
	if proposedPool != nil {
		if err := proposedPool.Validate(); err != nil {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "schema",
				Passed:  false,
				Code:    "INVALID_POOL",
				Message: err.Error(),
			})
			return res
		}
	}
	res.Checks = append(res.Checks, PreflightCheck{
		Name:    "schema",
		Passed:  true,
		Message: "Schema and OwnershipPlan validation passed",
	})

	// Step 2: Worst-case proto.Size() budget check
	if proposedProfile != nil {
		nodeProf := &v1alpha1.MockNodeProfile{
			APIVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindProfile,
			Metadata:   proposedProfile.Metadata,
			Spec:       proposedProfile.Spec,
		}
		maxBytes, limit, err := EstimateProfileWorstCaseProtoBytes(nodeProf)
		res.WorstCaseProtoBytes = maxBytes
		res.BudgetLimitBytes = limit
		if err != nil {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "proto_budget",
				Passed:  false,
				Code:    "BUDGET_EXCEEDED",
				Message: err.Error(),
			})
		} else {
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "proto_budget",
				Passed:  true,
				Message: fmt.Sprintf("Worst-case ListAndWatch size %d bytes <= budget %d bytes", maxBytes, limit),
			})
		}
	}

	// Build candidate active pool set (replacing proposedPool if already present, or omitting removed pool).
	candidatePools := make([]*v1alpha1.MockNodePool, 0, len(allPools)+1)
	replaced := false
	for _, p := range allPools {
		if proposedPool != nil && p.Metadata.Name == proposedPool.Metadata.Name {
			candidatePools = append(candidatePools, proposedPool)
			replaced = true
			continue
		}
		if removingNodeName != "" && p.Metadata.Name == perNodePoolName(removingNodeName) {
			continue
		}
		candidatePools = append(candidatePools, p)
	}
	if proposedPool != nil && !replaced {
		candidatePools = append(candidatePools, proposedPool)
	}

	// Step 3: NodePool overlap conflict check
	matchesByNode := make(map[string][]string)
	var targetNodes []string
	for _, n := range nodes {
		for _, p := range candidatePools {
			if p.Spec.Paused {
				continue
			}
			if p.MatchesNode(n.Labels) {
				matchesByNode[n.Name] = append(matchesByNode[n.Name], p.Metadata.Name)
				if proposedPool != nil && p.Metadata.Name == proposedPool.Metadata.Name {
					targetNodes = append(targetNodes, n.Name)
				}
			}
		}
	}
	if removingNodeName != "" {
		targetNodes = []string{removingNodeName}
	}
	sort.Strings(targetNodes)
	res.MatchedNodes = targetNodes

	for _, n := range nodes {
		owners := matchesByNode[n.Name]
		if len(owners) > 1 {
			sort.Strings(owners)
			// Only fail if proposedPool is involved in the overlap (or when checking globally).
			involved := proposedPool == nil
			for _, o := range owners {
				if proposedPool != nil && o == proposedPool.Metadata.Name {
					involved = true
					break
				}
			}
			if involved {
				res.ConflictedNodes = append(res.ConflictedNodes, NodeConflict{
					NodeName: n.Name,
					Pools:    owners,
				})
			}
		}
	}
	if len(res.ConflictedNodes) > 0 {
		res.OK = false
		if res.StatusCode == 200 {
			res.StatusCode = 409
		}
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "pool_overlap",
			Passed:  false,
			Code:    "NODE_POOL_CONFLICT",
			Message: fmt.Sprintf("node overlap detected on %d node(s)", len(res.ConflictedNodes)),
		})
	} else {
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "pool_overlap",
			Passed:  true,
			Message: fmt.Sprintf("No pool overlap conflicts (%d target node(s) matched)", len(targetNodes)),
		})
	}

	// Step 4: Target node capability & external plugin conflict check
	if proposedProfile != nil && len(targetNodes) > 0 {
		var capErrs []string
		needsL2 := false
		needsDRA := false
		kmockResources := make(map[string]bool)
		for _, g := range proposedProfile.Spec.AcceleratorGroups {
			if g.Fidelity == ownership.FidelityL2 {
				needsL2 = true
			}
			if dra.GroupUsesDRA(g) {
				needsDRA = true
			}
			for _, r := range g.OwnershipPlan.Resources {
				if r.Publisher == ownership.PublisherKmockGPU {
					kmockResources[r.ResourceName] = true
				}
			}
		}
		for _, nodeName := range targetNodes {
			st, hasStatus := statuses[nodeName]
			if !hasStatus {
				continue
			}
			if needsL2 && !st.Capabilities.L2Supported {
				reason := st.Capabilities.L2RejectReason
				if reason == "" {
					reason = "NRI socket unavailable on node"
				}
				capErrs = append(capErrs, fmt.Sprintf("node %q does not support L2 fidelity: %s", nodeName, reason))
			}
			if needsDRA && !st.Capabilities.DRAEnabled {
				capErrs = append(capErrs, fmt.Sprintf("node %q agent does not have DRA enabled (--enable-dra=true)", nodeName))
			}
			for _, extRes := range st.Capabilities.ObservedExternalPlugins {
				if kmockResources[extRes] {
					capErrs = append(capErrs, fmt.Sprintf("node %q already has external plugin publishing %q (E02 conflict)", nodeName, extRes))
				}
			}
		}
		if len(capErrs) > 0 {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "node_capabilities",
				Passed:  false,
				Code:    "CAPABILITY_UNSUPPORTED",
				Message: strings.Join(capErrs, "; "),
			})
		} else {
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "node_capabilities",
				Passed:  true,
				Message: "All target nodes satisfy fidelity, DRA, and external-plugin checks",
			})
		}
	}

	// Step 5: Active GPU Pod allocation guard
	for _, nodeName := range targetNodes {
		st, hasStatus := statuses[nodeName]
		if !hasStatus {
			continue
		}
		for _, alloc := range st.Allocations {
			if alloc.Phase == model.AllocationPhaseReleased || alloc.Phase == model.AllocationPhaseRevoked || alloc.Phase == model.AllocationPhaseFailed {
				continue
			}
			devs := make([]string, 0, len(alloc.Entries))
			for _, e := range alloc.Entries {
				devs = append(devs, e.DeviceUID)
			}
			res.BlockingPods = append(res.BlockingPods, agent.BlockingPodInfo{
				PodUID:        alloc.PodUID,
				Namespace:     alloc.Namespace,
				PodName:       alloc.PodName,
				ContainerName: alloc.ContainerName,
				Devices:       devs,
			})
		}
		for _, bp := range st.BlockingPods {
			// Deduplicate if already captured from Allocations.
			dup := false
			for _, existing := range res.BlockingPods {
				if existing.PodUID == bp.PodUID && existing.ContainerName == bp.ContainerName {
					dup = true
					break
				}
			}
			if !dup {
				res.BlockingPods = append(res.BlockingPods, bp)
			}
		}
	}
	if len(res.BlockingPods) > 0 {
		res.OK = false
		res.RequiresDrain = true
		if res.StatusCode == 200 {
			res.StatusCode = 409
		}
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "active_allocations",
			Passed:  false,
			Code:    "ACTIVE_ALLOCATIONS_BLOCKING",
			Message: fmt.Sprintf("%d active GPU Pod allocation(s) must be drained before mutating node GPU configuration", len(res.BlockingPods)),
		})
	} else {
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "active_allocations",
			Passed:  true,
			Message: "No active GPU Pod allocations blocking configuration change",
		})
	}

	return res
}
